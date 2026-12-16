#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare standalone JetStream original-history timing with official Go."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from nats.js.api import ConsumerConfig, ReplayPolicy
from public_api import encode, request, require, subscription_barrier
import public_api
from recovered_pause import GO, one, sha, sub

S, TOPIC, C = "READINGS", "samples.temperature", "WORKER"
NEXT = f"$JS.API.CONSUMER.MSG.NEXT.{S}."
CREATE = f"$JS.API.CONSUMER.CREATE.{S}."
DATA = bytes(range(256))
MIN_TIMER_SLACK = .055
MAX_TIMER_SLACK = .200
IMMEDIATE_LIMIT = .130


async def stream(c, storage="memory"):
    await c.jetstream().add_stream(name=S, subjects=[TOPIC], storage=storage)


async def event(c, n):
    r = await c.jetstream().publish(TOPIC, DATA + bytes([n]))
    require(r.seq == n, f"ordinary publication {n}")


async def prepare(c, *, file=False, n=3):
    await stream(c, "file" if file else "memory")
    await event(c,1)
    for i in range(2,n+1):
        await asyncio.sleep(.175 if i==2 else .225)
        await event(c,i)


async def consumer(c, name=C, *, original=True, inbox=None):
    params = dict(durable_name=name, ack_policy="explicit" if inbox is None else "none",
                  replay_policy=ReplayPolicy.ORIGINAL if original else ReplayPolicy.INSTANT)
    if inbox is not None:
        params["deliver_subject"] = inbox.subject
    info = await c.jetstream().add_consumer(S, ConsumerConfig(**params))
    require(info.config.replay_policy == params["replay_policy"], "persistent replay policy")
    return info


async def pull(c, name=C, *, batch=1, age=3_000_000_000, no_wait=False):
    inbox = await sub(c)
    start = time.monotonic()
    await c.publish(NEXT+name,encode(dict(batch=batch,expires=age,no_wait=no_wait)),reply=inbox.subject)
    return start,inbox


async def read(inbox, seqs):
    got = []
    for n in seqs:
        m = await inbox.next_msg(timeout=2.5)
        observed = time.monotonic()
        require(m.subject == TOPIC and m.data == DATA+bytes([n])
                and m.metadata.sequence.stream == n and m.metadata.num_delivered == 1,
                f"ordinary data {n}; status {m.headers}")
        got.append((m,observed))
    return got


def pace(rows, *, start, immediate=False):
    observed = [rows[0][1]-start] + [b[1]-a[1] for a,b in zip(rows,rows[1:])]
    require(0 <= observed[0] <= MAX_TIMER_SLACK, f"immediate first delivery {observed[0]:.3f}s")
    source = [(b[0].metadata.timestamp-a[0].metadata.timestamp).total_seconds() for a,b in zip(rows,rows[1:])]
    for actual,expected in zip(observed[1:],source):
        require(expected >= .145, f"fixtures must have a deliberate stored gap: {expected:.3f}s")
        if immediate:
            require(0 <= actual < IMMEDIATE_LIMIT, f"live/immediate interval was paced {actual:.3f}s")
        else:
            require(max(.035,expected-MIN_TIMER_SLACK) <= actual <= expected+MAX_TIMER_SLACK,
                    f"expected source interval {expected:.3f}s, got {actual:.3f}s")
    return {"actual_ms":[round(n*1000) for n in observed],"source_ms":[round(n*1000) for n in source]}


async def ack(rows):
    for msg,_ in rows:
        reply = await msg.ack_sync(timeout=1.5)
        require(not reply.headers and not reply.data,"ordinary ACK confirmation")


async def pulsed(_s,c):
    await prepare(c)
    await consumer(c)
    await consumer(c,"INSTANT",original=False)
    start,subr = await pull(c,batch=3)
    delayed = await read(subr,(1,2,3))
    r=pace(delayed,start=start)
    await ack(delayed)
    start,inbox = await pull(c,"INSTANT",batch=3)
    immediate = await read(inbox,(1,2,3))
    i=pace(immediate,start=start,immediate=True)
    await ack(immediate)
    return {"pull":[1,2,3],"preserved_gaps":2,"instant_contrast":True},{"original":r,"instant":i}


async def lazy(_s,c):
    await prepare(c,n=2)
    await consumer(c)
    # A first pull arriving long after consumer creation still has no
    # initial delay. The second waits its historical interval after it
    # is actually requested, even if the caller was idle much longer.
    await asyncio.sleep(.320)
    start,subr=await pull(c)
    first=await read(subr,(1,))
    t=pace(first,start=start)
    await ack(first)
    await asyncio.sleep(.320)
    start,subr=await pull(c)
    last=await read(subr,(2,))
    expected=(last[0][0].metadata.timestamp-first[0][0].metadata.timestamp).total_seconds()
    actual=last[0][1]-start
    require(expected-MIN_TIMER_SLACK <= actual <= expected+MAX_TIMER_SLACK,
            f"new request expected historical interval {expected:.3f}s, got {actual:.3f}s")
    await ack(last)
    return {"late_first":True,"clock_not_anchored_to_create":True,"separate_requests":2},\
           {"first":t,"second_request_to_data_ms":round(actual*1000),"source_ms":round(expected*1000)}


async def pushed(_s,c):
    await prepare(c)
    inbox=await sub(c)
    start=time.monotonic()
    await consumer(c,"PUSH",inbox=inbox)
    rows=await read(inbox,(1,2,3))
    trace=pace(rows,start=start)
    return {"push":[1,2,3],"preserved_gaps":2,"acks_none":True},trace


async def tailed(_s,c):
    await prepare(c,n=2)
    await consumer(c)
    start,inbox=await pull(c,batch=2)
    h=await read(inbox,(1,2));ht=pace(h,start=start)
    await ack(h)
    # Observe the explicit end of history through an ordinary empty pull
    # before publishing the two live records. This is not a test of
    # publications racing the catch-up transition.
    _,empty=await pull(c,no_wait=True,age=0)
    m=await empty.next_msg(timeout=2.5)
    require((m.headers or {}).get("Status")=="404","ready live tail initially empty")
    await event(c,3)
    await asyncio.sleep(.225)
    await event(c,4)
    start,live=await pull(c,batch=2)
    later=await read(live,(3,4))
    lt=pace(later,start=start,immediate=True)
    await ack(later)
    return {"history_paced":True,"empty_changeover":404,"live_immediate":[3,4]},\
           {"history":ht,"live":lt}


async def restored(s,c):
    await prepare(c,file=True)
    await consumer(c)
    start,i=await pull(c)
    got=await read(i,(1,)); pace(got,start=start)
    await ack(got)
    js=c.jetstream()
    d=await js.consumer_info(S,C)
    require((d.ack_floor.stream_seq,d.num_pending)==(1,2),"durable checkpoint")
    await c.close()
    s.stop()
    s.start()
    async with s.connection() as r:
        d=await r.jetstream().consumer_info(S,C)
        require(d.config.replay_policy==ReplayPolicy.ORIGINAL and
                (d.ack_floor.stream_seq,d.num_pending,d.num_waiting)==(1,2,0),"normal restart")
        start,i=await pull(r,batch=2)
        later=await read(i,(2,3))
        trace=pace(later,start=start)
        await ack(later)
        d=await r.jetstream().consumer_info(S,C)
        require((d.ack_floor.stream_seq,d.num_pending)==(3,0),"normal ACK after restart")
    return {"graceful_restart":True,"first_unread":[2,3],"ack_floor":3,"pacing_restarted":True},trace


async def expiry(_s,c):
    await prepare(c,n=2)
    await consumer(c)
    age=85_000_000
    start,i=await pull(c,batch=2,age=age)
    got=await read(i,(1,2))
    trace=pace(got,start=start)
    require(got[1][1]-start > age/1e9+.025,"second message sent after the selected pull's original deadline")
    await ack(got)
    d=await c.jetstream().consumer_info(S,C)
    require((d.ack_floor.stream_seq,d.num_waiting)==(2,0),"selected delivery after original expiry")
    return {"initially_admitted_count":2,"second_arrived_after_deadline":True,"ack_floor":2},trace


async def immutable(_s,c):
    await stream(c)
    await consumer(c)
    cfg={"durable_name":C,"ack_policy":"explicit","replay_policy":"instant"}
    r=await request(c,CREATE+C,{"stream_name":S,"action":"update","config":cfg},"consumer_create")
    error=r.get("error",{})
    require("replay policy can not be updated" in error.get("description",""),"immutable replay policy")
    d=await c.jetstream().consumer_info(S,C)
    require(d.config.replay_policy==ReplayPolicy.ORIGINAL,"no update leaked")
    return {"code":error["code"],"err_code":error["err_code"],"description":error["description"]},{}


CASES={"pull_vs_instant":pulsed,"on_new_request":lazy,"push":pushed,"live_tail":tailed,
       "orderly_restart":restored,"selected_before_expiry":expiry,"immutable":immutable}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve();r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and a.repeat>0 and
            not a.report.exists() and version("nats-py")=="2.17.0","pinned inputs and fresh report")
    out={"fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),
         "go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),"rows":[]}
    for n in range(1,a.repeat+1):
        for k in a.case or CASES:
            row={"round":n,"case":k}
            for label,binary in (("go",g),("rust",r)):
                if binary is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-ordinary-replay-") as d:
                    try:
                        row[label],row[label+"_timing"]=await one(binary,CASES[k],Path(d))
                    except Exception as e:
                        row[label+"_error"]=(type(e).__name__+": "+str(e))[:210]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(n,k,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"binary changed")
    a.report.write_text(json.dumps(out,indent=2)+"\n")
    require(all(row["status"] in ("ORACLE_OK","MATCH") for row in out["rows"]),"comparison had nonmatching rows")


if __name__=="__main__":
    asyncio.run(main())
