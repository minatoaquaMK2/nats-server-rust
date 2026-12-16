#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Ordinary BackOff semantics using the official client and disposable servers."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from nats.js.api import ConsumerConfig
from recovered_pause import GO, sha, one, sub
from public_api import request, require, subscription_barrier

S,C,TOPIC="MEASURE","WORKER","probe.readings"
CREATE=f"$JS.API.CONSUMER.CREATE.{S}.{C}"
INFO=f"$JS.API.CONSUMER.INFO.{S}.{C}"
NEXT=f"$JS.API.CONSUMER.MSG.NEXT.{S}.{C}"
BODY=bytes(range(256))*4
NANO=10**9


def ns(second):
    return round(second*NANO)


async def stream(c):
    await c.jetstream().add_stream(name=S,subjects=[TOPIC],storage="file")


async def configure(c, *, backoff=None, action=None, **opts):
    cfg=ConsumerConfig(durable_name=C,ack_policy="explicit",**opts).as_dict()
    if backoff is not None:
        cfg["backoff"]=[ns(x) for x in backoff]
    raw={"stream_name":S,"config":cfg}
    if action:
        raw["action"]=action
    return await request(c,CREATE,raw,"consumer_create")


async def info(c):
    return await request(c,INFO,b"","consumer_info")


async def seed(c, *samples):
    for n,data in enumerate(samples,1):
        a=await c.jetstream().publish(TOPIC,data,headers={"Nats-Msg-Id":f"sample-{n}"})
        require(a.seq==n,"fresh stream")


async def fetch(c,s,wait=3,batch=1):
    await c.publish(NEXT,json.dumps({"batch":batch,"expires":ns(wait)}).encode(),reply=s.subject)
    await subscription_barrier(c)
    return await s.next_msg(timeout=wait+1)


async def queue(c,s,seconds=4):
    await c.publish(NEXT,json.dumps({"batch":1,"expires":ns(seconds)}).encode(),reply=s.subject)
    await subscription_barrier(c)


def payload(m,seq,attempt,expected=BODY):
    require(m.subject==TOPIC and m.data==expected,"correct record bytes")
    require(m.headers["Nats-Msg-Id"]==f"sample-{seq}","preserved user header")
    meta=m.metadata
    require((meta.sequence.stream,meta.num_delivered)==(seq,attempt),
            f"fresh delivery metadata expected stream {seq}, attempt {attempt}")
    return time.monotonic()


def interval(actual,expected,label):
    # Candidate host polls the engine on a short tick. Use compatible ranges,
    # not microsecond timing identity; reject substantially early delivery.
    # Expected backoff intervals chosen far apart so a fixed first delay fails.
    require(expected-.046 <= actual <= expected+.50,
            f"{label}: elapsed {actual:.3f}, expected at least {expected-.046:.3f}")


async def config(s,c):
    await stream(c)
    for opts,expected in [({"backoff":[.1,.2,.3],"max_deliver":2},10116),
                          ({"backoff":[.1,-.2],"max_deliver":2},10184)]:
        error=await configure(c,**opts)
        require(error.get("error",{}).get("err_code")==expected,error.get("error"))
    r=await configure(c,backoff=[.18,.47,.68],ack_wait=9,max_deliver=3)
    require("error" not in r,r.get("error"))
    ci=await info(c)
    require(ci["config"]["max_deliver"]==3,"length equality accepted")
    require(ci["config"]["ack_wait"]==ns(.18) and ci["config"]["backoff"]==[ns(.18),ns(.47),ns(.68)],
            "first backoff overrides ack wait; ordering retained")
    r=await configure(c,backoff=[.21,.52],max_deliver=-1,action="update",description="ordinary change")
    require("error" not in r,r.get("error"))
    ci=await info(c)
    require(ci["config"]["ack_wait"]==ns(.21) and ci["config"]["backoff"]==[ns(.21),ns(.52)] and
            ci["config"]["max_deliver"]==-1,"editable and default unbounded")
    r=await configure(c,backoff=[],ack_wait=1.5,max_deliver=4,action="update",description="plain wait")
    require("error" not in r,r.get("error"))
    ci=await info(c)
    require(ci["config"].get("backoff") is None and ci["config"]["ack_wait"]==ns(1.5),
            "clearing schedule should restore ordinary AckWait")
    return {"too_many":10116,"negative":10184,"equal_accepted":True,
            "first_wait":ns(.18),"updated_first":ns(.21),"cleared_wait":ns(1.5)}


async def pacing(s,c):
    await stream(c)
    await seed(c,BODY)
    r=await configure(c,backoff=[.21,.54],ack_wait=7,max_deliver=5)
    require("error" not in r,r.get("error"))
    inbox=await sub(c)
    measured=payload(await fetch(c,inbox),1,1)
    for attempt,delay in [(2,.21),(3,.54),(4,.54)]:
        m=await fetch(c,inbox)
        fresh=payload(m,1,attempt)
        interval(fresh-measured,delay,str(attempt))
        measured=fresh
    await m.ack_sync(timeout=2)
    state=await info(c)
    require(state["num_ack_pending"]==0 and state["ack_floor"]["stream_seq"]==1,
            "confirmed ack clears pending")
    return {"attempts":[1,2,3,4],"schedule_ns":[ns(.21),ns(.54),ns(.54)],"ack_floor":1}


async def independent(s,c):
    await stream(c)
    await seed(c,BODY,BODY+b"two")
    r=await configure(c,backoff=[.22,.93],max_deliver=6)
    require("error" not in r,r.get("error"))
    x=await sub(c)
    t=payload(await fetch(c,x),1,1)
    a=await fetch(c,x)
    # Normal new record may be available sooner than retry for the first.
    t2=payload(a,2,1,BODY+b"two")
    m=await fetch(c,x)
    t3=payload(m,1,2)
    interval(t3-t,.22,"first independent deadline")
    n=await fetch(c,x)
    t4=payload(n,2,2,BODY+b"two")
    interval(t4-t2,.22,"second independent deadline")
    await m.ack_sync(timeout=2)
    await n.ack_sync(timeout=2)
    return {"streams":[1,2,1,2],"attempts":[1,1,2,2],"independent":True}


async def restart(s,c):
    await stream(c)
    await seed(c,BODY)
    r=await configure(c,backoff=[.21,1.4],max_deliver=5)
    require("error" not in r,r.get("error"))
    inbox=await sub(c)
    payload(await fetch(c,inbox),1,1)
    prior=payload(await fetch(c,inbox),1,2)
    await c.close()
    s.stop(hard=True); s.start()
    async with s.connection() as c2:
        state=await info(c2)
        require(state["config"]["backoff"]==[ns(.21),ns(1.4)] and state["num_ack_pending"]==1,
                "durable schedule and pending count")
        sub2=await sub(c2)
        m=await fetch(c2,sub2)
        elapsed=payload(m,1,3)-prior
        # Go rebuilds its pending timer in bounded recovery batches; its
        # first check after reopen can be later than the configured deadline.
        # Preserve the phase and lower bound; latency distributions differ.
        require(1.33 <= elapsed <= 3., f"post-restart interval {elapsed:.3f}s")
        await m.ack_sync(timeout=2)
        state=await info(c2)
        require(state["num_ack_pending"]==0 and state["ack_floor"]["stream_seq"]==1,
                "post-restart ack")
    return {"pending_after_restart":1,"attempt":3,"last_wait_ns":ns(1.4),"ack_floor":1}


async def progression(s,c):
    await stream(c)
    await seed(c,BODY)
    r=await configure(c,backoff=[.18,.72],max_deliver=6)
    require("error" not in r,r.get("error"))
    x=await sub(c)
    payload(await fetch(c,x),1,1)
    m=await fetch(c,x)
    since=payload(m,1,2)
    await asyncio.sleep(.18)
    await m.in_progress()
    await subscription_barrier(c)
    sent=time.monotonic()
    m=await fetch(c,x)
    next_at=payload(m,1,3)
    interval(next_at-sent,.72,"progress reset uses current backoff step")
    require(next_at-since>.75,"progress had no effect")
    # Ordinary immediate NAK is not governed by the timeout schedule.
    await m.nak()
    sent=time.monotonic()
    m=await fetch(c,x)
    took=payload(m,1,4)-sent
    require(took<.40,f"ordinary NAK unexpectedly waited {took:.3f}s")
    await m.ack_sync(timeout=2)
    return {"progress_attempt":3,"progress_interval_ns":ns(.72),"immediate_nak_attempt":4,"ack_floor":1}


async def max_deliver(s,c):
    await stream(c)
    await seed(c,BODY)
    r=await configure(c,backoff=[.20,.46],max_deliver=2)
    require("error" not in r,r.get("error"))
    x=await sub(c)
    t=payload(await fetch(c,x),1,1)
    y=payload(await fetch(c,x),1,2)
    interval(y-t,.20,"final retry")
    await queue(c,x,seconds=.9)
    timeout=await x.next_msg(timeout=2)
    require(not timeout.data and (timeout.headers or {}).get("Status")=="408",
            "max delivery attempt must stop")
    remaining=await c.jetstream().stream_info(S)
    stat=await info(c)
    require(remaining.state.messages==1 and stat["num_ack_pending"]==0,
            "retained record with exhausted delivery")
    return {"attempts":[1,2],"next_status":408,"stream_messages":1,"ack_pending":0}


CASES={"config":config,"paced_tail":pacing,"independent":independent,"restart":restart,
       "progress_and_nak":progression,"max_deliver":max_deliver}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve()
    r=a.rust.resolve() if a.rust else None
    require(not a.report.exists() and a.repeat>0 and sha(g)==GO and (r is None or sha(r)!=GO),
            "pinned input and fresh output")
    report={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
            "script_sha256":sha(__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for k in a.case or CASES:
            row={"case":k,"round":n}
            for label,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                try:
                    with TemporaryDirectory(prefix="nats-backoff-") as tmp:
                        row[label]=await one(exe,CASES[k],Path(tmp))
                except Exception as e:
                    row[label+"_error"]=type(e).__name__+": "+str(e)[:212]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else
                           "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            report["rows"].append(row)
            print(n,k,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==report["rust_sha256"]),"executable changed")
    a.report.write_text(json.dumps(report,indent=2)+"\n")
    require(all(row["status"] in ("MATCH","ORACLE_OK") for row in report["rows"]),"gate failed")

if __name__=="__main__":
    asyncio.run(main())
