#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Settle legitimate deliveries across two official nats-py pull readers."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nats.js.api import ConsumerConfig
from public_api import require
from recovered_pause import GO,sha,one

S="MEASURE"
TOPIC="measure.signal"
DATA=bytes(range(256))*6


async def prepare(c,*,retention="limits",audit=False):
    js=c.jetstream()
    await js.add_stream(name=S,subjects=[TOPIC],storage="file",retention=retention)
    await js.add_consumer(S,ConsumerConfig(durable_name="TEAM",ack_policy="all",
                                           max_ack_pending=2,ack_wait=12))
    if audit:
        await js.add_consumer(S,ConsumerConfig(durable_name="AUDIT",ack_policy="explicit"))
    for i in (1,2,3):
        ack=await js.publish(TOPIC,DATA+bytes([i]),headers={"Nats-Msg-Id":f"M{i}"})
        require(ack.seq==i,"fresh stream")


async def reader(c,stream=S,name="TEAM",topic=TOPIC):
    return await c.jetstream().pull_subscribe(topic,durable=name,stream=stream)


async def next_record(sub,seq,*,topic=TOPIC,maximum=None):
    [m]=await sub.fetch(batch=1,timeout=2.5)
    require(m.subject==topic and m.data==DATA+bytes([seq]),"ordinary body")
    require(m.headers.get("Nats-Msg-Id")==f"M{seq}","ordinary user header")
    meta=m.metadata
    require(meta.sequence.stream==seq and meta.num_delivered==1,"original delivery")
    if maximum is not None:
        require(meta.sequence.consumer==maximum,"consumer delivery sequence")
    return m


async def known_sync(msg):
    ack=await msg.ack_sync(timeout=.8)
    require(not ack.data and not ack.headers,"expected empty ACK confirmation")


async def settled(c,name="TEAM",stream=S):
    d=await c.jetstream().consumer_info(stream,name)
    return (d.ack_floor.consumer_seq,d.ack_floor.stream_seq,d.num_ack_pending,d.num_pending)


async def cumulative(s,c):
    await prepare(c)
    a=await reader(c)
    left=await next_record(a,1,maximum=1)
    async with s.connection() as c2:
        b=await reader(c2)
        right=await next_record(b,2,maximum=2)
        require(await settled(c)==(0,0,2,1),"both readers have pending messages")
        await known_sync(right)
        require(await settled(c)==(2,2,0,1),"TEAM shares the cumulative ACK floor")
        # The first reader is acting on its previously received legitimate
        # message. It has not already called any ACK method on the object.
        await known_sync(left)
        require(await settled(c)==(2,2,0,1),"older confirmation changed settled positions")
        third=await next_record(a,3,maximum=3)
        await known_sync(third)
        require(await settled(c)==(3,3,0,0),"ordinary next message")
    return {"readers":2,"after_cumulative":[2,2,0,1],"settled_ack":"confirmed","next_stream":3}


async def retention(s,c):
    await prepare(c,retention="interest",audit=True)
    a=await reader(c)
    m1=await next_record(a,1)
    auditor=await reader(c,name="AUDIT")
    audit_first=await next_record(auditor,1)
    async with s.connection() as c2:
        b=await reader(c2)
        m2=await next_record(b,2)
        await known_sync(m2)
        require((await settled(c,"AUDIT"))[:3]==(0,0,1),"another consumer remained independent")
        before=(await c.jetstream().stream_info(S)).state.messages
        require(before==3,"other consumer holds ordinary interest")
        await known_sync(m1)
        require((await c.jetstream().stream_info(S)).state.messages==before,
                "duplicate confirmation did not change retention")
        require((await settled(c,"AUDIT"))[:3]==(0,0,1),"AUDIT does not share TEAM state")
        await known_sync(audit_first)
        # The reference can asynchronously dispatch the retention change.
        async with asyncio.timeout(1.5):
            while (await c.jetstream().stream_info(S)).state.messages!=2:
                await asyncio.sleep(.015)
    return {"team_floor":2,"held_by_another_consumer":3,"retained_after_its_ack":2,
            "duplicate_confirmation":"no retention change"}


async def restart(s,c):
    await prepare(c)
    m1=await next_record(await reader(c),1)
    async with s.connection() as c2:
        m2=await next_record(await reader(c2),2)
        await known_sync(m2)
    require(await settled(c)==(2,2,0,1),"normal cumulative ACK floor before restart")
    await c.close()
    s.stop();s.start()
    async with s.connection() as reopened:
        require(await settled(reopened)==(2,2,0,1),"orderly close retained the ACK floor")
        before=s.image_sha()
        # Same exact reply subject that the client actually received. Retrying
        # the ordinary confirmed ACK through nats-py after the old session closes
        # is the documented application round trip, not a fabricated ACK.
        confirm=await reopened.request(m1.reply,b"+ACK",timeout=.85)
        require(not confirm.data and not confirm.headers,"older receipt confirmed after restart")
        after=s.image_sha()
        require(before is None or before==after,"settled ACK rewrote native durable image")
        require(await settled(reopened)==(2,2,0,1),"retried receipt changed restored positions")
        next=await next_record(await reader(reopened),3)
        await known_sync(next)
    return {"graceful_restart":True,"restore_floor":2,"older_confirmed":True,"next_stream":3}


async def scope(s,c):
    await prepare(c)
    js=c.jetstream()
    await js.add_stream(name="SEPARATE",subjects=["separate.signal"],storage="file")
    await js.add_consumer("SEPARATE",ConsumerConfig(durable_name="TEAM",ack_policy="all"))
    for n in (1,2):
        await js.publish("separate.signal",DATA+bytes([n]),headers={"Nats-Msg-Id":f"M{n}"})
    w=await reader(c)
    first=await next_record(w,1)
    second=await next_record(w,2)
    its=await reader(c,stream="SEPARATE",topic="separate.signal")
    independent=await next_record(its,1,topic="separate.signal")
    await known_sync(second)
    await known_sync(first)
    require(await settled(c,stream="SEPARATE")== (0,0,1,1),"same name in a second stream unchanged")
    await known_sync(independent)
    require(await settled(c,stream="SEPARATE")== (1,1,0,1),"second stream independent confirmation")
    return {"matching_consumer_names":True,"first_stream_floor":2,"other_stream_floor":1}


CASES={"two_readers":cumulative,"interest_retention":retention,"orderly_restart":restart,"stream_local":scope}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--rounds",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve()
    r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and not a.report.exists() and a.rounds>0,
            "pinned binary and new report")
    report={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"fixture_sha256":sha(__file__),
            "nats_py":version("nats-py"),"rows":[]}
    for n in range(1,a.rounds+1):
        for k in a.case or CASES:
            row={"round":n,"case":k}
            for label,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-ackall-ordinary-") as tmp:
                    try:
                        row[label]=await one(exe,CASES[k],Path(tmp))
                    except Exception as failure:
                        row[label+"_error"]=type(failure).__name__+": "+str(failure)[:193]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else
                           "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            print(n,k,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
            report["rows"].append(row)
    require(sha(g)==GO and (r is None or sha(r)==report["rust_sha256"]),"server changed")
    a.report.write_text(json.dumps(report,indent=2)+"\n")
    require(all(row["status"] in ("ORACLE_OK","MATCH") for row in report["rows"]),"reference or candidate failed")

if __name__=="__main__":
    asyncio.run(main())
