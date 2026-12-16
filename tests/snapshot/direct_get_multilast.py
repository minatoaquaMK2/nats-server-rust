#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise ordinary Direct Get last-per-subject snapshot pages with nats-py."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nats.errors import TimeoutError
from nats.js.api import ConsumerConfig
from direct_get_batch import BODY,COLOR,DIRECT,GET,RAW_HEADER,S,TOPICS,stream_state
from direct_get_start_time import iso,seed,stored,stream
import direct_get_batch
import direct_get_start_time
from public_api import encode,request,require,subscription_barrier
import public_api
from recovered_pause import GO,one,sha,sub

FILTERS=["events.keep.*","events.other"]


async def collect(c,req,source,*,timestamps=True):
    box=await sub(c)
    rows=[]; terminal=None
    try:
        await c.publish(DIRECT,encode(req),reply=box.subject)
        for _ in range(12):
            m=await box.next_msg(timeout=1.8)
            require(m.subject==box.subject and not m.reply,"ordinary direct reply envelope")
            h=m.headers or {}
            status=h.get("Status")
            if status is not None:
                require(not m.data,"empty terminal response")
                terminal=dict(h)
                break
            n=int(h["Nats-Sequence"])
            require(h["Nats-Stream"]==S and h["Nats-Subject"]==source[n] and
                    m.data==BODY+bytes([n]) and h["Color"]=="violet","original body and headers")
            if timestamps:
                r=await request(c,GET,{"seq":n},"stream_msg_get")
                require(r["message"]["time"]==h["Nats-Time-Stamp"],"exact server-assigned timestamp")
            rows.append({"sequence":n,"subject":h["Nats-Subject"],"pending":int(h["Nats-Num-Pending"]),
                         "previous":int(h["Nats-Last-Sequence"]),"same_timestamp":timestamps})
        else:
            raise AssertionError("ordinary bounded page must terminate")
        try:
            await box.next_msg(timeout=.05)
        except TimeoutError:
            pass
        else:
            raise AssertionError("nothing should follow the terminal frame")
    finally:
        await box.unsubscribe()
    return {"records":rows,"terminal":terminal}


async def add(c,n,subject):
    a=await c.jetstream().publish(subject,BODY+bytes([n]),headers=COLOR)
    require(a.seq==n,"ordinary publication")


async def latest(_s,c):
    src,_=await seed(c,TOPICS)
    chosen=["events.keep.*","events.other","events.keep.a","events.keep.b","events.keep.a"]
    first=await collect(c,{"multi_last":chosen},src)
    second=await collect(c,{"multi_last":list(reversed(chosen)),"batch":0},src)
    require(first==second,"selector order/overlap must not change newest concrete records")
    return {"latest":first,"order_independent":True}


async def resume(_s,c):
    src,_=await seed(c,TOPICS)
    first=await collect(c,{"multi_last":FILTERS,"batch":2},src)
    for n,topic in enumerate(["events.keep.a","events.keep.c","events.other"],9):
        await add(c,n,topic)
        src[n]=topic
    fixed_cap=await collect(c,{"multi_last":FILTERS,"seq":6,"up_to_seq":8,"batch":3},src)
    ended=await collect(c,{"multi_last":FILTERS,"seq":9,"up_to_seq":8,"batch":3},src)
    recent=await collect(c,{"multi_last":FILTERS,"seq":8,"batch":3},src)
    return {"first":first,"pinned_continuation":fixed_cap,"cursor_after_pinned":ended,"new_snapshot":recent}


async def upper(_s,c):
    src,t=await seed(c,TOPICS)
    by_seq=await collect(c,{"multi_last":FILTERS,"up_to_seq":4},src)
    by_time=await collect(c,{"multi_last":FILTERS,"up_to_time":iso(t[5],330)},src)
    later=await collect(c,{"multi_last":FILTERS,"up_to_time":iso(t[5]+1)},src)
    before=await collect(c,{"multi_last":FILTERS,"up_to_time":iso(t[1])},src)
    above=await collect(c,{"multi_last":FILTERS,"up_to_seq":30},src)
    return {"inclusive_seq":by_seq,"exclusive_at_stored_time":by_time,"one_ns_later":later,
            "at_first_time":before,"ceiling_past_head":above}


async def soft(_s,c):
    src,_=await seed(c,TOPICS)
    f=["events.keep.*"]
    n=len(src[3].encode())+len(RAW_HEADER)+len(BODY)+1
    minimal=await collect(c,{"multi_last":f,"max_bytes":1},src)
    exact=await collect(c,{"multi_last":f,"max_bytes":n},src)
    higher=await collect(c,{"multi_last":f,"max_bytes":n+1},src)
    require(minimal==exact,"complete threshold-crossing record")
    return {"stored_cost":n,"one_byte":minimal,"exact":exact,"one_more":higher}


async def no_match(_s,c):
    await stream(c)
    empty=await collect(c,{"multi_last":FILTERS},{})
    await add(c,1,"events.keep.a")
    src={1:"events.keep.a"}
    unmatched=await collect(c,{"multi_last":["events.unknown.*"]},src)
    mutually_exclusive=await collect(c,{"multi_last":FILTERS,"up_to_seq":1,"up_to_time":"2024-01-01T00:00:00Z"},src)
    return {"empty":empty,"unmatched":unmatched,"conflicted_bounds":mutually_exclusive}


async def durable(s,c):
    src,_=await seed(c,TOPICS,file=True,max_per=1)
    await c.jetstream().add_consumer(S,ConsumerConfig(durable_name="READER",ack_policy="explicit"))
    initial=await stream_state(c)
    before=await collect(c,{"multi_last":["events.>"]},src)
    await c.close()
    s.stop();s.start()
    async with s.connection() as r:
        after=await collect(r,{"multi_last":["events.>"]},src)
        require(before==after and await stream_state(r)==initial,"same snapshot across orderly store reopen")
        d=await r.jetstream().consumer_info(S,"READER")
        require((d.delivered.consumer_seq,d.ack_floor.consumer_seq,d.num_pending)==(0,0,5),
                "read-only request does not advance the durable position")
    return {"reopened":after,"unchanged_consumer":True}


async def cap(_s,c):
    await stream(c)
    # Ordinary catalog-sized snapshot. This fixture is disposable and
    # local; the first request returns no ordinary records by design.
    catalog={}
    for n in range(1,1026):
        key=f"events.catalog.key{n}"
        catalog[n]=key
        await c.publish(key,BODY+bytes([n%256]),headers=COLOR)
    await subscription_barrier(c)
    async with asyncio.timeout(3):
        while (await stream_state(c))[2] != 1025:
            await asyncio.sleep(.012)
    too_many=await collect(c,{"multi_last":["events.catalog.*"],"batch":1},catalog)
    at_cap=await collect(c,{"multi_last":["events.catalog.*"],"batch":1,"up_to_seq":1024},catalog)
    require((await stream_state(c))[2]==1025,"over-limit read did not change stored catalog")
    return {"over_scope":too_many,"at_1024_with_batch_one":at_cap,"unchanged_catalog":True}


CASES={"overlap_latest":latest,"pinned_sequence_resume":resume,"upper_ceiling":upper,"soft_byte_limit":soft,
       "empty_and_validation":no_match,"file_restart":durable,"ordinary_result_cap":cap}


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
            and a.repeat>0 and version("nats-py")=="2.17.0","pinned input binaries, client, new report")
    d={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
       "fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),
       "batch_helper_sha256":sha(direct_get_batch.__file__),"time_helper_sha256":sha(direct_get_start_time.__file__),
       "rows":[]}
    for n in range(1,a.repeat+1):
        for case in a.case or CASES:
            row={"round":n,"case":case}
            for name,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-ordinary-multilast-") as tmp:
                    try:
                        row[name]=await one(exe,CASES[case],Path(tmp))
                    except Exception as e:
                        row[name+"_error"]=(type(e).__name__+": "+str(e))[:190]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            d["rows"].append(row)
            print(n,case,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==d["rust_sha256"]),"binary unchanged")
    a.report.write_text(json.dumps(d,indent=2)+"\n")
    require(all(row["status"] in ("ORACLE_OK","MATCH") for row in d["rows"]),"comparison did not match")


if __name__=="__main__":
    asyncio.run(main())
