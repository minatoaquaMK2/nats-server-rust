#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare Direct Get start_time with exact stored nanoseconds on real servers."""
import argparse
import asyncio
import calendar
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from nats.js.api import ConsumerConfig
from direct_get_batch import BODY,COLOR,GET,S,TOPICS,collect,stream_state
import direct_get_batch
from public_api import request,require
import public_api
from recovered_pause import GO,one,sha

NS=1_000_000_000


def stored_nanos(iso):
    fields=re.fullmatch(r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{1,9}))?Z",iso)
    require(fields is not None,"stored RFC3339 UTC timestamp")
    whole=calendar.timegm(datetime.strptime(fields[1],"%Y-%m-%dT%H:%M:%S").timetuple())
    return whole*NS+int((fields[2] or "").ljust(9,"0"))


def iso(nanos,offset=0):
    whole,frac=divmod(nanos,NS)
    local=datetime.fromtimestamp(whole,timezone.utc)+timedelta(minutes=offset)
    hours,minutes=divmod(abs(offset),60)
    zone="Z" if not offset else f"{'+' if offset>0 else '-'}{hours:02}:{minutes:02}"
    return local.strftime("%Y-%m-%dT%H:%M:%S")+f".{frac:09}"+zone


async def stream(c,*,file=False,max_per=None):
    opts={"name":S,"subjects":["events.>"],"storage":"file" if file else "memory","allow_direct":True}
    if max_per is not None:
        opts["max_msgs_per_subject"]=max_per
    await c.jetstream().add_stream(**opts)


async def publish(c,n,topic):
    a=await c.jetstream().publish(topic,BODY+bytes([n]),headers=COLOR)
    require(a.seq==n,"ordinary publication")


async def stored(c,n):
    r=await request(c,GET,{"seq":n},"stream_msg_get")
    require("message" in r,"configured stored message still exists")
    return stored_nanos(r["message"]["time"])


async def seed(c,topics=TOPICS,*,file=False,max_per=None):
    await stream(c,file=file,max_per=max_per)
    clocks=[]
    for n,topic in enumerate(topics,1):
        if n>1:
            await asyncio.sleep(.014)
        await publish(c,n,topic)
        clocks.append(await stored(c,n))
    require(all(a+1 < b for a,b in zip(clocks,clocks[1:])),"actual reference has distinct nanosecond cutoffs")
    return dict(enumerate(topics,1)),dict(enumerate(clocks,1))


async def boundaries(_s,c):
    src,t=await seed(c,TOPICS[:5])
    before=await collect(c,{"start_time":iso(t[1]-1)},src,single=True)
    exact=await collect(c,{"start_time":iso(t[3])},src,single=True)
    later=await collect(c,{"start_time":iso(t[3]+1),"batch":0},src,single=True)
    lower=await collect(c,{"start_time":"1969-12-31T23:59:59.999999999Z"},src,single=True)
    return {"before_first":before,"exact":exact,"one_ns_later":later,"ordinary_pre_epoch":lower}


async def filtered(_s,c):
    src,t=await seed(c)
    req={"start_time":iso(t[3]+1),"next_by_subj":"events.keep.*"}
    whole=await collect(c,{**req,"batch":2},src)
    byte=await collect(c,{**req,"batch":3,"max_bytes":1},src)
    one_match=await collect(c,req,src,single=True)
    resume=await collect(c,{"seq":8,"next_by_subj":"events.keep.*","batch":3},src)
    return {"window":whole,"byte_boundary":byte,"unary_filter":one_match,"sequence_resume":resume}


async def offsets(_s,c):
    src,t=await seed(c,TOPICS[:6])
    west=await collect(c,{"start_time":iso(t[4],-210),"batch":1},src)
    east=await collect(c,{"start_time":iso(t[4],330),"batch":1},src)
    utc=await collect(c,{"start_time":iso(t[4]),"batch":1},src)
    off_by_one=await collect(c,{"start_time":iso(t[4]+1,330)},src,single=True)
    require(west==east==utc,"same instant must select the same record")
    return {"west":west,"east":east,"utc":utc,"later_local":off_by_one}


async def empty_single(_s,c):
    await stream(c)
    empty=await collect(c,{"start_time":"2020-01-02T03:04:05Z","batch":3},{})
    await publish(c,1,TOPICS[0])
    s={1:TOPICS[0]}
    t=await stored(c,1)
    one_exact=await collect(c,{"start_time":iso(t),"batch":2},s)
    future=await collect(c,{"start_time":iso(t+1)},s,single=True)
    future_batch=await collect(c,{"start_time":iso(t+1),"batch":3,
                                  "next_by_subj":"events.keep.*"},s)
    return {"empty":empty,"one_at_exact":one_exact,"future_unary":future,"future_batch":future_batch}


async def file_hole(s,c):
    topics=("events.keep.a","events.keep.b","events.keep.a","events.keep.b","events.other")
    src,t=await seed(c,topics,file=True,max_per=1)
    js=c.jetstream()
    await js.add_consumer(S,ConsumerConfig(durable_name="READER",ack_policy="explicit"))
    require(t[2]<t[3],"ordinary compacted timestamp gap")
    old=await stream_state(c)
    first=await collect(c,{"start_time":iso(t[2]),"batch":4},src)
    require(await stream_state(c)==old,"source counters unchanged")
    if s.image_sha() is not None:
        h=s.image_sha()
        await collect(c,{"start_time":iso(t[3]),"batch":1},src)
        require(h==s.image_sha(),"direct-get does not rewrite the native durable image")
    await c.close()
    s.stop();s.start()
    async with s.connection() as r:
        again=await collect(r,{"start_time":iso(t[2]),"batch":4},src)
        require(again==first and await stream_state(r)==old,"same retained records and time boundary across restart")
        later=await collect(r,{"start_time":iso(t[5]+1),"batch":2},src)
        d=await r.jetstream().consumer_info(S,"READER")
        require((d.delivered.consumer_seq,d.ack_floor.consumer_seq,d.num_pending)==(0,0,3),
                "time reads don't advance consumer state")
    return {"starts_after_compaction_hole":again,"later_than_retained_tail":later,
            "durable_not_advanced":True,"restored":True}


async def admission(_s,c):
    src,t=await seed(c,TOPICS[:2])
    cutoff=iso(t[1])
    seq_conflict=await collect(c,{"seq":1,"start_time":cutoff,"batch":2},src)
    last_conflict=await collect(c,{"last_by_subj":TOPICS[0],"start_time":cutoff},src,single=True)
    invalid=await collect(c,{"start_time":"2026-02-30T01:23:45Z","batch":1},src)
    wrong_type=await collect(c,{"start_time":1234,"batch":1},src)
    null_fallback=await collect(c,{"seq":2,"start_time":None},src,single=True)
    return {"seq_conflict":seq_conflict,"last_conflict":last_conflict,"bad_date":invalid,
            "bad_type":wrong_type,"null_unary":null_fallback}


CASES={"exact_boundaries":boundaries,"filter_and_continuation":filtered,"offset_equivalence":offsets,
       "empty_and_future":empty_single,"compacted_file_restart":file_hole,"ordinary_validation":admission}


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
            and a.repeat>0 and version("nats-py")=="2.17.0","exact binaries, client and new report")
    out={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
         "fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),
         "direct_fixture_sha256":sha(direct_get_batch.__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for key in a.case or CASES:
            row={"round":n,"case":key}
            for tag,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-ordinary-time-direct-") as tmp:
                    try:
                        row[tag]=await one(exe,CASES[key],Path(tmp))
                    except Exception as e:
                        row[tag+"_error"]=(type(e).__name__+": "+str(e))[:200]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(n,key,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"binary changed")
    a.report.write_text(json.dumps(out,indent=2)+"\n")
    require(all(row["status"] in ("MATCH","ORACLE_OK") for row in out["rows"]),"comparison did not match")


if __name__=="__main__":
    asyncio.run(main())
