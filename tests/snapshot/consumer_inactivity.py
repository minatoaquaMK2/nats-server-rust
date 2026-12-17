#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Disposable JetStream pull consumers: ordinary inactivity boundaries."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from nats.js.api import ConsumerConfig
from nats.js.errors import NotFoundError

from public_api import encode, require, subscription_barrier
import public_api
from recovered_pause import GO, one, sha, sub

S="INACTIVITY"
TOPIC="inactivity.probe"
C="WORKER"
AUDIT="AUDIT"
THRESHOLD=.36
DATA=b"synthetic application record"


async def setup(c, *, ack_wait, max_deliver=-1, publish=True):
    js=c.jetstream()
    await js.add_stream(name=S, subjects=[TOPIC], storage="file")
    await js.add_consumer(S,ConsumerConfig(durable_name=AUDIT,ack_policy="explicit"))
    if publish:
        require((await js.publish(TOPIC,DATA)).seq==1,"first publication")
    since=time.monotonic()
    cfg=ConsumerConfig(durable_name=C,ack_policy="explicit",ack_wait=ack_wait,
                       max_deliver=max_deliver,inactive_threshold=THRESHOLD)
    created=await js.add_consumer(S,cfg)
    require(created.config.inactive_threshold==THRESHOLD and created.config.ack_wait==ack_wait,
            "requested cleanup and ACK policy")
    return since


async def exists(c):
    try:
        return await c.jetstream().consumer_info(S,C)
    except NotFoundError as exc:
        require(exc.err_code==10014,"normal consumer-not-found response")
        return None


async def alive(c, *, outstanding=None, waiting=None, why):
    state=await exists(c)
    require(state is not None,why)
    if outstanding is not None:
        require(state.num_ack_pending==outstanding,"unexpected outstanding deliveries")
    if waiting is not None:
        require(state.num_waiting==waiting,"unexpected number of waiting requests")
    return state


async def sleep_until(at):
    await asyncio.sleep(max(0,at-time.monotonic()))


async def gone(c, *, base, earliest, latest):
    while True:
        elapsed=time.monotonic()-base
        require(elapsed<=latest,f"disposable consumer was not cleaned up by {latest:.2f}s")
        if await exists(c) is None:
            actual=time.monotonic()-base
            require(actual>=earliest-.03,f"cleanup happened before the grace period ({actual:.3f}s)")
            return round(actual*1000)
        await asyncio.sleep(.045)


async def witness(c,expected):
    js=c.jetstream()
    ordinary=await js.stream_info(S)
    audit=await js.consumer_info(S,AUDIT)
    require(ordinary.state.messages==expected and audit.delivered.stream_seq==0
            and audit.num_pending==expected and audit.num_ack_pending==0,
            "unrelated durable and limits-retention messages must be unchanged")


async def deliver(c):
    bound=await c.jetstream().pull_subscribe(TOPIC,stream=S,durable=C)
    [m]=await bound.fetch(1,timeout=1.5)
    require(m.data==DATA and m.metadata.sequence.stream==1 and m.metadata.num_delivered==1,
            "ordinary original delivery before inactivity")
    return m,time.monotonic()


async def pending_horizon(server,c):
    wait=2.65
    await setup(c,ack_wait=wait,max_deliver=1)
    _,t=await deliver(c)
    await sleep_until(t+1.49)  # Longer than threshold plus the Go pull jitter cap.
    await alive(c,outstanding=1,waiting=0,why="unacked work disappeared during the ACK window")
    await sleep_until(t+wait+.15)
    await alive(c,waiting=0,why="cleanup did not leave idle grace after the ACK window")
    removed=await gone(c,base=t,earliest=wait+THRESHOLD,latest=wait+THRESHOLD+1.80)
    await witness(c,1)
    server.stop(hard=True)
    server.start()
    async with server.connection() as reopened:
        require(await exists(reopened) is None,"cleanup reappeared after process restart")
        await witness(reopened,1)
    return {"unacked_alive_through_ack_and_idle_window":True,"removed_durably":True,
            "other_consumer_unchanged":True,"retained_stream_messages":1},{"removed_ms":removed}


async def successful_ack(_server,c):
    await setup(c,ack_wait=7.)
    m,t=await deliver(c)
    await sleep_until(t+1.49)
    await alive(c,outstanding=1,waiting=0,why="worker must be able to ACK within its allowed window")
    receipt=await m.ack_sync(timeout=1)
    require(not receipt.data and not receipt.headers,"confirmed ordinary ACK")
    settled=time.monotonic()
    await sleep_until(settled+.18)
    state=await alive(c,outstanding=0,waiting=0,why="ACK should restart the idle grace period")
    require(state.ack_floor.stream_seq==1,"ACK advanced stream floor")
    removed=await gone(c,base=settled,earliest=THRESHOLD,latest=THRESHOLD+1.8)
    await witness(c,1)
    return {"confirmed_ack_floor":1,"cleanup_did_not_wait_for_old_ack_deadline":True,
            "other_consumer_unchanged":True},{"removed_after_ack_ms":removed}


async def waiting_expiry(_server,c):
    await setup(c,ack_wait=7.,publish=False)
    inbox=await sub(c)
    await subscription_barrier(c)
    timeout=1.86
    issued=time.monotonic()
    await c.publish(f"$JS.API.CONSUMER.MSG.NEXT.{S}.{C}",
                    encode({"batch":1,"expires":round(timeout*1e9)}),reply=inbox.subject)
    await subscription_barrier(c)
    await sleep_until(issued+1.49)
    await alive(c,outstanding=0,waiting=1,why="live pull should protect an idle reader")
    due=await inbox.next_msg(timeout=1.4)
    require((due.headers or {}).get("Status")=="408" and due.data==b"","regular pull timeout")
    observed=time.monotonic()
    await sleep_until(observed+.18)
    await alive(c,outstanding=0,waiting=0,why="expired pull should start new idle grace")
    removed=await gone(c,base=issued+timeout,earliest=THRESHOLD,latest=THRESHOLD+1.80)
    await witness(c,0)
    return {"kept_unexpired_wait":True,"expiration_status":"408","timeout_restarted_grace":True,
            "other_consumer_unchanged":True},{"removed_after_scheduled_expiry_ms":removed}


CASES={"pending_ack_horizon":pending_horizon,"ack_restarts_idle":successful_ack,"pull_timeout_restarts_idle":waiting_expiry}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve(strict=True)
    r=a.rust.resolve(strict=True) if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and a.repeat>0 and not a.report.exists()
            and version("nats-py")=="2.17.0","pinned programs and unused report")
    out={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
         "fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for case in a.case or CASES:
            row={"round":n,"case":case}
            for key,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-inactivity-gate-") as d:
                    try:
                        async with asyncio.timeout(9):
                            row[key],row[key+"_timing"]=await one(exe,CASES[case],Path(d))
                    except Exception as e:
                        row[key+"_error"]=type(e).__name__+": "+str(e)[:210]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(n,case,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"executables changed")
    with a.report.open("x") as f:
        f.write(json.dumps(out,indent=2)+"\n")
    require(all(row["status"] in ("MATCH","ORACLE_OK") for row in out["rows"]),"inactivity compatibility gap")


if __name__=="__main__":
    asyncio.run(main())
