#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise bounded, read-only Direct Get batches using official nats-py."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nats.errors import TimeoutError
from nats.js.api import ConsumerConfig
from public_api import encode, request, require
import public_api
from recovered_pause import GO, one, sha, sub

S="EVENTS"
DIRECT=f"$JS.API.DIRECT.GET.{S}"
GET=f"$JS.API.STREAM.MSG.GET.{S}"
BODY=bytes(range(256))
COLOR={"Color":"violet"}
RAW_HEADER=b"NATS/1.0\r\nColor: violet\r\n\r\n"
TOPICS=("events.keep.a","events.other","events.keep.b","events.keep.a",
        "events.other","events.keep.deep.path","events.keep.c","events.keep.a")


async def seed(c,topics=TOPICS,*,file=False,cap=None,allow=True):
    opts={"name":S,"subjects":["events.>"],"storage":"file" if file else "memory","allow_direct":allow}
    if cap is not None:
        opts["max_msgs_per_subject"]=cap
    js=c.jetstream()
    await js.add_stream(**opts)
    for n,topic in enumerate(topics,1):
        got=await js.publish(topic,BODY+bytes([n]),headers=COLOR)
        require(got.seq==n,"ordinary binary publish")
    return dict(enumerate(topics,1))


async def stream_state(c):
    s=(await c.jetstream().stream_info(S)).state
    return [s.first_seq,s.last_seq,s.messages,s.bytes,s.consumer_count]


def project(m):
    return {k:m.headers[k] for k in ("Status","Description","Nats-Num-Pending","Nats-Last-Sequence")
            if k in (m.headers or {})}


async def collect(c, req, source, *, single=False):
    i=await sub(c)
    rows=[]
    end=None
    try:
        await c.publish(DIRECT,encode(req),reply=i.subject)
        for _ in range(len(source)+1):
            m=await i.next_msg(timeout=1.6)
            require(not m.reply and m.subject==i.subject,"read response on its reply inbox")
            if (m.headers or {}).get("Status"):
                require(not m.data,"no body in terminal status")
                end=project(m)
                break
            h=m.headers or {}
            n=int(h["Nats-Sequence"])
            require(h["Nats-Stream"]==S and h["Nats-Subject"]==source[n] and
                    m.data==BODY+bytes([n]) and h["Color"]=="violet","original data and header")
            old=await request(c,GET,{"seq":n},"stream_msg_get")
            require(old["message"]["time"]==h["Nats-Time-Stamp"],"exact stored timestamp")
            row={"stream_seq":n,"topic":source[n],"timestamp_matches_store":True,"original_header":h["Color"]}
            if "Nats-Num-Pending" in h:
                row["pending"]=int(h["Nats-Num-Pending"])
            if "Nats-Last-Sequence" in h:
                row["previous"]=int(h["Nats-Last-Sequence"])
            rows.append(row)
            if single:
                break
        else:
            raise AssertionError("a finite batch must terminate")
        try:
            await i.next_msg(timeout=.055)
        except TimeoutError:
            pass
        else:
            raise AssertionError("exactly one terminal result per ordinary request")
    finally:
        await i.unsubscribe()
    return {"records":rows,"terminal":end}


async def wildcard(_s,c):
    src=await seed(c)
    image=await stream_state(c)
    first=await collect(c,{"seq":3,"next_by_subj":"events.keep.*","batch":2},src)
    resumed=await collect(c,{"seq":5,"next_by_subj":"events.keep.*","batch":2},src)
    require(await stream_state(c)==image,"both requests are read-only")
    return {"inclusive_filtered":first,"resumed":resumed,"unchanged":True}


async def compacted(_s,c):
    topics=("events.keep.a","events.keep.b","events.keep.a","events.keep.b","events.keep.c","events.other")
    src=await seed(c,topics,cap=1)
    single=await collect(c,{"seq":2},src,single=True)
    require(single["terminal"]=={"Status":"404","Description":"Message Not Found"},"unary lookup does not skip holes")
    before=await stream_state(c)
    batch=await collect(c,{"seq":2,"batch":8},src)
    require(await stream_state(c)==before,"no mutation of compacted stream")
    return {"exact_hole":single,"skips_compacted_holes":batch,"unchanged":True}


async def bytes_max(_s,c):
    src=await seed(c,TOPICS[:4])
    charge=len(src[1].encode())+len(RAW_HEADER)+len(BODY)+1
    def req(n):
        return {"seq":1,"batch":4,"max_bytes":n}
    tiny=await collect(c,req(1),src)
    exact=await collect(c,req(charge),src)
    over=await collect(c,req(charge+1),src)
    return {"first_cost":charge,"one_byte_budget":tiny,"exact_cost":exact,"one_above":over}


async def empty(_s,c):
    src=await seed(c)
    unmatched=await collect(c,{"seq":1,"batch":3,"next_by_subj":"events.unknown.*"},src)
    later=await collect(c,{"seq":40,"batch":3},src)
    return {"unmatched_filter":unmatched,"beyond_tail":later}


async def zero_one(_s,c):
    src=await seed(c,TOPICS[:3])
    unary=await c.jetstream().get_msg(S,seq=1,direct=True)
    require(unary.data==BODY+b"\x01" and unary.seq==1 and "Nats-Num-Pending" not in unary.headers,
            "stock single-get client")
    zero=await collect(c,{"seq":1,"batch":0},src,single=True)
    one_batch=await collect(c,{"seq":1,"batch":1},src)
    return {"stock_unary":1,"zero":zero,"one":one_batch}


async def durable(s,c):
    src=await seed(c,TOPICS[:5],file=True)
    js=c.jetstream()
    await js.add_consumer(S,ConsumerConfig(durable_name="READER",ack_policy="explicit"))
    first=await collect(c,{"seq":1,"next_by_subj":"events.keep.*","batch":4},src)
    d=await js.consumer_info(S,"READER")
    require((d.delivered.stream_seq,d.ack_floor.stream_seq,d.num_pending)==(0,0,5),
            "direct reads don't consume from a durable")
    f=await stream_state(c)
    await c.close()
    s.stop();s.start()
    async with s.connection() as r:
        again=await collect(r,{"seq":1,"next_by_subj":"events.keep.*","batch":4},src)
        require(again==first and await stream_state(r)==f,"file stream and read shape retained")
        d=await r.jetstream().consumer_info(S,"READER")
        require((d.delivered.stream_seq,d.ack_floor.stream_seq,d.num_pending)==(0,0,5),
                "durable positions unaffected after restart")
        pull=await r.jetstream().pull_subscribe_bind(consumer="READER",stream=S)
        [m]=await pull.fetch(1,timeout=1.5)
        require(m.metadata.sequence.stream==1 and m.data==BODY+b"\x01","ordinary durable resumes from real first")
        await m.ack_sync(timeout=1.2)
    return {"restart":again,"durable_unchanged":True,"first_normal_pull":1}


CASES={"wildcard_resume":wildcard,"compacted_holes":compacted,"byte_threshold":bytes_max,
       "no_results":empty,"batch_zero_one":zero_one,"file_restart":durable}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve();r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and not a.report.exists()
            and a.repeat>0 and version("nats-py")=="2.17.0","pinned binaries and new report")
    d={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
       "fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for case in a.case or CASES:
            row={"round":n,"case":case}
            for label,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-ordinary-direct-batch-") as dpath:
                    try:
                        row[label]=await one(exe,CASES[case],Path(dpath))
                    except Exception as e:
                        row[label+"_error"]=(type(e).__name__+": "+str(e))[:190]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            d["rows"].append(row)
            print(n,case,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==d["rust_sha256"]),"binary unchanged")
    a.report.write_text(json.dumps(d,indent=2)+"\n")
    require(all(row["status"] in ("MATCH","ORACLE_OK") for row in d["rows"]),"comparison did not match")


if __name__=="__main__":
    asyncio.run(main())
