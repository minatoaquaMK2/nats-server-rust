#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Independently validate the recovered standalone PAUSE implementation.

Use only disposable state and local test processes. A failing reference
control is different from a Rust failure. Neither kind is counted as a pass.
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

import nats
from nats.js.api import ConsumerConfig
import public_api as wire
from public_api import Server, encode, request, require, subscription_barrier

GO = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
STREAM, DURABLE, TOPIC = "READINGS", "RECEIVER", "sensor.temp"
BODY = hashlib.shake_256(b'nats-pause-test-fixture').digest(12_288)
BASE = "$JS.API.CONSUMER."
PAUSE = BASE + f"PAUSE.{STREAM}.{DURABLE}"
INFO = BASE + f"INFO.{STREAM}.{DURABLE}"
NEXT = BASE + f"MSG.NEXT.{STREAM}.{DURABLE}"
EVENT = f"$JS.EVENT.ADVISORY.CONSUMER.PAUSE.{STREAM}.{DURABLE}"
ZERO = "0001-01-01T00:00:00Z"


def sha(path):
    with Path(path).open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def stamp(secs=45):
    dt = datetime.now(timezone.utc) + timedelta(seconds=secs)
    seconds, fraction = dt.strftime("%Y-%m-%dT%H:%M:%S.%f").split(".")
    return seconds + "." + fraction + "237Z"


async def setup(c, *, until=None, **config):
    js = c.jetstream()
    await js.add_stream(name=STREAM, subjects=[TOPIC], storage="file")
    for i in range(1, 3):
        ack = await js.publish(TOPIC, BODY+bytes([i]), headers={"Nats-Msg-Id":f"M{i}"})
        require(ack.seq == i, "fresh stream sequence")
    raw = ConsumerConfig(durable_name=DURABLE, ack_policy="explicit", **config).as_dict()
    if until is not None:
        raw["pause_until"] = until
    r = await request(c, BASE+f"CREATE.{STREAM}.{DURABLE}",
                      {"stream_name":STREAM,"config":raw},"consumer_create")
    require("error" not in r,r.get("error"))
    return r


async def info(c):
    return await request(c, INFO, b"", "consumer_info")


async def change(c, when=None, *, payload=None):
    raw = b"" if when is None else {"pause_until":when}
    if payload is not None:
        raw = payload
    return await request(c, PAUSE, raw, "consumer_pause")


async def sub(c, subject=None):
    subscription = await c.subscribe(subject or c.new_inbox())
    await subscription_barrier(c)
    return subscription


async def enqueue(c, inbox, **request_options):
    body = dict(batch=1,expires=4_000_000_000)
    body.update(request_options)
    await c.publish(NEXT, encode(body), reply=inbox.subject)
    await subscription_barrier(c)


async def message(s, seq, attempt=1, *, heartbeat=False, ack=True):
    async with asyncio.timeout(3):
        m = await s.next_msg(timeout=2.9)
        while heartbeat and not m.data and (m.headers or {}).get("Status") == "100":
            m = await s.next_msg(timeout=2.9)
    require(m.subject == TOPIC and m.data == BODY+bytes([seq]), "wrong data or sequence")
    require(m.headers.get("Nats-Msg-Id") == f"M{seq}", "wrong persisted header")
    require(m.metadata.sequence.stream == seq and m.metadata.num_delivered == attempt, "delivery metadata")
    if ack:
        await m.ack_sync(timeout=2)
    return m


async def quiet(s, secs=.1):
    try:
        unexpected = await s.next_msg(timeout=secs)
    except nats.errors.TimeoutError:
        return
    raise AssertionError(f"unexpected message {unexpected.subject}, data bytes={len(unexpected.data)}")


async def evt(s, paused, stamp):
    m = await s.next_msg(timeout=2)
    event = json.loads(m.data)
    require(m.subject == EVENT, "wrong advisory subject")
    require(event.get("type") == "io.nats.jetstream.advisory.v1.consumer_pause" and
            len(event.get("id","")) == 22, "invalid advisory envelope")
    require((event["stream"],event["consumer"]) == (STREAM,DURABLE), "advisory destination")
    require(event["paused"] is paused and event["pause_until"] == stamp, "wrong transition")
    return event["id"]


async def manual(s, c):
    await setup(c)
    until = stamp()
    events = await sub(c, EVENT)
    paused = await change(c, until)
    require(paused["paused"] is True and paused["pause_until"] == until and
            paused["pause_remaining"] > 0, "manual pause")
    edge = await evt(events, True, until)
    i = await info(c)
    require(i["paused"] and i["config"]["metadata"]["_nats.req.level"] == "1", "paused state")
    waiting = await sub(c)
    await enqueue(c, waiting)
    await quiet(waiting)
    resumed = await change(c)
    require(resumed["paused"] is False and resumed["pause_until"] == ZERO, "manual resume")
    require(await evt(events, False, ZERO) != edge, "advisory id reused")
    await message(waiting, 1)
    i = await info(c)
    require(i.get("paused",False) is False and i["ack_floor"]["stream_seq"] == 1,
            "manual resume delivery/ack floor")
    return {"transitions":[True,False],"first_seq":1,"ack_floor":1}


async def timer(s, c):
    events = await sub(c, EVENT)
    until = stamp(2.0)
    seeded = await setup(c, until=until)
    require(seeded["paused"] and seeded["config"]["pause_until"] == until, "pause on creation")
    first = await evt(events, True, until)
    waiting = await sub(c)
    deadline = datetime.fromisoformat(until).timestamp()
    await enqueue(c, waiting)
    await quiet(waiting)
    await message(waiting, 1)
    require(time.time() >= deadline, "data was delivered before deadline")
    require(await evt(events, False, until) != first, "expiry did not emit new advisory")
    await quiet(events,.12)
    i = await info(c)
    require(i.get("paused",False) is False and i["config"]["pause_until"] == until, "elapsed timestamp")
    return {"automatic":True,"once_only":True,"deadline_retained":True,"first_seq":1}


async def push_beats(s, c):
    destination = await sub(c)
    until = stamp()
    await setup(c, until=until, deliver_subject=destination.subject, idle_heartbeat=.12)
    m = await destination.next_msg(timeout=2)
    require(not m.data and m.headers.get("Status") == "100" and
            m.headers.get("Description") == "Idle Heartbeat", "push heartbeat while paused")
    i = await info(c)
    require(i["paused"] and i["num_pending"] == 2, "heartbeat moved data cursor")
    await change(c)
    await message(destination, 1,heartbeat=True)
    return {"heartbeat":100,"data_after_resume":1}


async def status(s, c):
    until = stamp()
    await setup(c, until=until)
    wait = await sub(c)
    await enqueue(c, wait,no_wait=True,expires=0)
    r = await wait.next_msg(timeout=2)
    require(not r.data and r.headers.get("Status") == "404", "paused no-wait request")
    await enqueue(c,wait,expires=600_000_000,idle_heartbeat=180_000_000)
    seen = []
    async with asyncio.timeout(2):
        while True:
            m = await wait.next_msg(timeout=1.5)
            require(not m.data, "unexpected paused data")
            h = m.headers["Status"]
            seen.append(h)
            if h != "100":
                break
    require(seen[0] == "100" and seen[-1] == "408", "paused waiting request outcomes")
    require((await info(c))["delivered"]["stream_seq"] == 0, "status advanced stream cursor")
    return {"no_wait":404,"heartbeat":100,"expires":408,"last_delivered":0}


async def ordinary(s, c):
    until = stamp()
    await setup(c, until=until)
    for conf in [{},{"pause_until":"1970-01-01T00:00:00Z"},{"pause_until":stamp(60)}]:
        r = await request(c, BASE+f"CREATE.{STREAM}.{DURABLE}",
            {"stream_name":STREAM,"action":"update","config":{
             "durable_name":DURABLE,"ack_policy":"explicit","description":"update",**conf}},
            "consumer_create")
        require(r["config"]["pause_until"] == until and r["paused"], "ordinary update altered pause")
    require((await info(c))["config"]["description"] == "update","ordinary update was ignored wholesale")
    r = await change(c,"1970-01-01T00:00:00Z")
    require(r["paused"] is False and r["pause_until"] == "1970-01-01T00:00:00Z",
            "elapsed epoch should not be confused with year-one zero")
    return {"normal_updates":3,"retained_pause":True,"epoch_different_from_zero":True}


async def cancellation(s, c):
    until = stamp()
    await setup(c, until=until)
    abandoned = await sub(c)
    await enqueue(c,abandoned)
    require((await info(c))["num_waiting"] == 1, "no waiting request to cancel")
    await abandoned.unsubscribe()
    await subscription_barrier(c)
    await change(c)
    surviving = await sub(c)
    await enqueue(c,surviving)
    await message(surviving,1)
    return {"cancelled_inbox_advanced_cursor":False,"first_seq":1}


async def ack_and_retry(s, c):
    await setup(c, ack_wait=.28)
    waiting = await sub(c)
    await enqueue(c,waiting)
    first = await message(waiting,1,ack=False)
    await enqueue(c,waiting)
    second = await message(waiting,2,ack=False)
    await change(c,stamp())
    await first.ack_sync(timeout=2)
    await enqueue(c,waiting)
    await quiet(waiting,.6)
    i = await info(c)
    require(i["ack_floor"]["stream_seq"] == 1 and i["num_ack_pending"] == 1,
            "ack during pause")
    await change(c)
    retried = await message(waiting,2,attempt=2)
    require(second.reply != retried.reply, "retry did not update delivery identity")
    return {"ack_while_paused":1,"retry_after_resume":2,"attempt":2}


async def restart(s, c):
    until = stamp()
    await setup(c,until=until)
    waiting = await sub(c)
    await enqueue(c,waiting)
    await quiet(waiting)
    await c.close()
    s.stop(hard=True)
    s.start()
    async with s.connection() as reopened:
        i = await info(reopened)
        require(i["paused"] and i["config"]["pause_until"] == until and i["num_waiting"] == 0,
                "durable deadline and transient request queue")
        w = await sub(reopened)
        await enqueue(reopened,w)
        await quiet(w)
        await change(reopened)
        await message(w,1)
    return {"durable_deadline":True,"stale_waiters":0,"first_seq":1}


CASES = {"manual":manual,"timer":timer,"push_heartbeat":push_beats,"pull_status":status,
         "ordinary_update":ordinary,"cancelled_pull":cancellation,
         "ack_redelivery":ack_and_retry,"sigkill_restart":restart}


async def one(path, test, folder):
    server = Server(path,folder)
    server.start()
    try:
        async with asyncio.timeout(12):
            async with server.connection() as c:
                return await test(server,c)
    finally:
        server.stop()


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
    require(sha(g)==GO and (r is None or sha(r)!=GO), "pinned distinct executables")
    require(a.repeat>0 and not a.report.exists(),"positive repeat and fresh report required")
    out={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"source_sha256":sha(__file__),
         "helper_sha256":sha(wire.__file__),"nats_py":version("nats-py"),"rows":[]}
    for turn in range(1,a.repeat+1):
        for name in a.case or CASES:
            row={"round":turn,"case":name}
            with TemporaryDirectory(prefix="nats-pause-recovered-") as folder:
                for label, path in (("go",g),("rust",r)):
                    if path is None or (label=="rust" and "go_error" in row):
                        break
                    try:
                        row[label]=await one(path,CASES[name],Path(folder)/label)
                    except Exception as exc:
                        row[label+"_error"]=type(exc).__name__+": "+str(exc)[:220]
                row["status"]=("ORACLE_ERROR" if "go_error" in row else
                               "ORACLE_OK" if r is None else
                               "CANDIDATE_ERROR" if "rust_error" in row else
                               "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(turn,name,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"test executable changed")
    a.report.write_text(json.dumps(out,indent=2)+"\n")
    require(all(row["status"]==("MATCH" if r else "ORACLE_OK") for row in out["rows"]),"scope not green")


if __name__ == "__main__":
    asyncio.run(main())
