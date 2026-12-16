#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare ordinary DeliverLastPerSubject positions and catch-up on real servers."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nats.js.api import ConsumerConfig
from public_api import encode, require
import public_api
from recovered_pause import GO, one, sha, sub

S,C="CATALOG","SNAPSHOT"
NEXT=f"$JS.API.CONSUMER.MSG.NEXT.{S}.{C}"
BODY=bytes(range(256))


async def setup(c,keys,*,storage="memory",max_per=None):
    js=c.jetstream()
    cfg={"name":S,"subjects":["catalog.>"],"storage":storage}
    if max_per is not None:
        cfg["max_msgs_per_subject"]=max_per
    await js.add_stream(**cfg)
    for n,key in enumerate(keys,1):
        await send(c,n,key)


async def send(c,n,key):
    out=await c.jetstream().publish("catalog."+key,BODY+bytes([n]))
    require(out.seq==n,"ordinary source order")


async def make(c,*,filter="catalog.key.*",multi=None,ack_policy="explicit"):
    cfg={"durable_name":C,"deliver_policy":"last_per_subject","ack_policy":ack_policy}
    if multi is not None:
        cfg["filter_subjects"]=multi
    elif filter is not None:
        cfg["filter_subject"]=filter
    d=await c.jetstream().add_consumer(S,ConsumerConfig(**cfg))
    require(d.config.deliver_policy=="last_per_subject","server applied requested policy")
    return info(d)


def info(d):
    return {"delivered":[d.delivered.consumer_seq,d.delivered.stream_seq],
            "floor":[d.ack_floor.consumer_seq,d.ack_floor.stream_seq],
            "num_pending":d.num_pending,"num_ack_pending":d.num_ack_pending}


async def view(c):
    return info(await c.jetstream().consumer_info(S,C))


async def worker(c):
    return await c.jetstream().pull_subscribe_bind(consumer=C,stream=S)


async def fetch(client,items,*,seq=1,ack=True):
    got=await client.fetch(len(items),timeout=2.5)
    require(len(got)==len(items),"exact ordinary pull count")
    for i,(m,(n,key)) in enumerate(zip(got,items),seq):
        require(m.subject=="catalog."+key and m.data==BODY+bytes([n]) and
                (m.metadata.sequence.stream,m.metadata.sequence.consumer,m.metadata.num_delivered)==(n,i,1),
                f"unexpected historical/live delivery {n} ({m.subject}, {m.metadata.sequence})")
        if ack:
            out=await m.ack_sync(timeout=1.5)
            require(not out.data and not out.headers,"ordinary ACK confirmation")
    return [m.metadata.sequence.stream for m in got]


async def no_more(c):
    inbox=await sub(c)
    try:
        await c.publish(NEXT,encode({"batch":1,"no_wait":True}),reply=inbox.subject)
        m=await inbox.next_msg(timeout=1.8)
        require((m.headers or {}).get("Status")=="404","tail must be quiescent")
    finally:
        await inbox.unsubscribe()


async def wildcard_live(_s,c):
    await setup(c,["noise.pre","key.a","key.a","key.b","key.a","noise.after"])
    created=await make(c)
    initial=await view(c)
    await send(c,7,"key.b")
    await send(c,8,"key.b")
    w=await worker(c)
    first=await fetch(w,[(4,"key.b")])
    middle=await view(c)
    second=await fetch(w,[(5,"key.a")],seq=2)
    boundary=await view(c)
    live=await fetch(w,[(7,"key.b"),(8,"key.b")],seq=3)
    await no_more(c)
    return {"create":created,"initial":initial,"first":first,"middle":middle,"last":second,
            "boundary":boundary,"live":live,"final":await view(c)}


async def multi(_s,c):
    await setup(c,["noise.pre","floor.a","floor.b","tick.a","floor.a","tick.b","noise.after"])
    created=await make(c,multi=["catalog.floor.*","catalog.tick.b"])
    w=await worker(c)
    chosen=await fetch(w,[(3,"floor.b"),(5,"floor.a"),(6,"tick.b")])
    finished=await view(c)
    await send(c,8,"tick.b")
    await send(c,9,"tick.b")
    live=await fetch(w,[(8,"tick.b"),(9,"tick.b")],seq=4)
    return {"create":created,"history":chosen,"finished":finished,"live":live,"final":await view(c)}


async def unmatched(_s,c):
    await setup(c,["noise.pre","noise.pre","noise.after"])
    created=await make(c)
    before=await view(c)
    await no_more(c)
    tail=await view(c)
    await send(c,4,"key.a")
    await send(c,5,"key.a")
    w=await worker(c)
    live=await fetch(w,[(4,"key.a"),(5,"key.a")])
    return {"create":created,"before":before,"empty_tail":tail,"live":live,"final":await view(c)}


async def one_per_storage(_s,c):
    await setup(c,["noise.pre","key.a","key.a","key.b","key.b","noise.after"],max_per=1)
    created=await make(c)
    w=await worker(c)
    chosen=await fetch(w,[(3,"key.a"),(5,"key.b")])
    boundary=await view(c)
    await send(c,7,"key.a")
    live=await fetch(w,[(7,"key.a")],seq=3)
    return {"create":created,"history":chosen,"boundary":boundary,"live":live,"final":await view(c)}


async def restart(s,c):
    await setup(c,["noise.pre","key.a","key.a","key.b","key.a","noise.after"],storage="file")
    created=await make(c)
    w=await worker(c)
    await fetch(w,[(4,"key.b")])
    image=await view(c)
    await c.close()
    s.stop();s.start()
    async with s.connection() as r:
        restored=await view(r)
        w=await worker(r)
        after=await fetch(w,[(5,"key.a")],seq=2)
        crossed=await view(r)
        await send(r,7,"key.a")
        live=await fetch(w,[(7,"key.a")],seq=3)
        final=await view(r)
    return {"create":created,"before_restart":image,"restored":restored,"remaining_history":after,
            "boundary":crossed,"live":live,"final":final}


async def no_ack(_s,c):
    await setup(c,["noise.pre","key.a","key.a","key.b","key.a","noise.after"])
    created=await make(c,ack_policy="none")
    w=await worker(c)
    history=await fetch(w,[(4,"key.b"),(5,"key.a")],ack=False)
    boundary=await view(c)
    await send(c,7,"key.b")
    live=await fetch(w,[(7,"key.b")],seq=3,ack=False)
    return {"create":created,"history":history,"boundary":boundary,"live":live,"final":await view(c)}


CASES={"wildcard_with_buffered_live":wildcard_live,"multiple_filters":multi,"initially_unmatched":unmatched,
       "compacted_stream":one_per_storage,"orderly_restart":restart,"ack_none_floor":no_ack}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve(); r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and not a.report.exists() and
            a.repeat>0 and version("nats-py")=="2.17.0","exact input binaries and fresh report")
    d={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
       "fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for k in a.case or CASES:
            row={"round":n,"case":k}
            for label,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-last-subject-") as t:
                    try:
                        row[label]=await one(exe,CASES[k],Path(t))
                    except Exception as e:
                        row[label+"_error"]=(type(e).__name__+": "+str(e))[:206]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            d["rows"].append(row)
            print(n,k,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==d["rust_sha256"]),"binary changed")
    a.report.write_text(json.dumps(d,indent=2)+"\n")
    require(all(row["status"] in ("ORACLE_OK","MATCH") for row in d["rows"]),"comparison had nonmatching rows")


if __name__=="__main__":
    asyncio.run(main())
