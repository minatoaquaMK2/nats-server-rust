#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare documented bounded JetStream pull requests using unmodified nats-py."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from public_api import encode, request, require, subscription_barrier
import public_api
from recovered_pause import GO, one, sha, sub

S,C,TOPIC="SAMPLES","READER","samples.feed"
NEXT=f"$JS.API.CONSUMER.MSG.NEXT.{S}."
CREATE=f"$JS.API.CONSUMER.CREATE.{S}."
BODY=bytes(range(256))


async def setup(c,n=3):
    await c.jetstream().add_stream(name=S,subjects=[TOPIC],storage="memory")
    for num in range(1,n+1):
        await send(c,num)


async def send(c,num):
    ack=await c.jetstream().publish(TOPIC,BODY+bytes([num]))
    require(ack.seq==num,"normal initial publication")


async def limit(c,name=C,**limits):
    cfg={"durable_name":name,"ack_policy":"explicit",**limits}
    j=await request(c,CREATE+name,{"stream_name":S,"config":cfg},"consumer_create")
    require("error" not in j,j.get("error"))
    require(all(j["config"][k]==v for k,v in limits.items()),"consumer accepted configured limits")


async def position(c,name=C):
    d=await c.jetstream().consumer_info(S,name)
    return [d.delivered.stream_seq,d.ack_floor.stream_seq,d.num_pending,d.num_ack_pending,d.num_waiting]


def status(m):
    require(not m.data and not m.reply and m.headers and "Status" in m.headers,
            f"expected header-only status instead of a data delivery")
    return dict(m.headers)


async def next_request(c,opts,name=C):
    # A normal JetStream delivery keeps its original wire subject. The
    # client's generic request mux demuxes by subject token, so use a
    # dedicated reply subscription, just like its pull-fetch path.
    inbox=await sub(c)
    try:
        await c.publish(NEXT+name,opts if isinstance(opts,bytes) else encode(opts),reply=inbox.subject)
        return await inbox.next_msg(timeout=1.6)
    finally:
        await inbox.unsubscribe()


async def reject(c,opts,name=C):
    before=await position(c,name)
    frame=status(await next_request(c,opts,name))
    require(before==await position(c,name),"rejected pull must not consume or enqueue anything")
    require(frame.keys()=={"Status","Description"},"bare refusal without residual data or budget")
    return frame


async def good(m,n):
    require(m.subject==TOPIC and m.data==BODY+bytes([n]) and
            m.metadata.sequence.stream==n and m.metadata.num_delivered==1,"ordinary binary delivery after gate")
    reply=await m.ack_sync(timeout=1.25)
    require(not reply.headers and not reply.data,"ordinary ACK confirmation")
    return n


async def stock_fetch(c,expected,*,name=C):
    stock=await c.jetstream().pull_subscribe_bind(consumer=name,stream=S)
    got=await stock.fetch(len(expected),timeout=1.1)
    require(len(got)==len(expected),"ordinary pull fetched requested count")
    return [await good(m,n) for m,n in zip(got,expected)]


async def batch(_s,c):
    await setup(c)
    await limit(c,max_batch=2)
    denied=await reject(c,{"batch":3,"expires":70_000_000})
    legacy=await reject(c,b"3")
    accepted=await stock_fetch(c,(1,2))
    final=await stock_fetch(c,(3,))
    return {"request":denied,"legacy_count":legacy,"exact_batch":accepted,"resume":final,
            "final":await position(c)}


async def expires(_s,c):
    await setup(c,n=2)
    await limit(c,max_expires=250_000_000)
    over=await reject(c,{"batch":1,"expires":380_000_000})
    exact=await good(await next_request(c,{"batch":1,"expires":250_000_000}),1)
    omitted=await good(await next_request(c,b""),2)
    expired=status(await next_request(c,{"batch":1,"expires":250_000_000}))
    require(expired=={"Status":"408","Description":"Request Timeout",
                      "Nats-Pending-Messages":"1","Nats-Pending-Bytes":"0"},
            "admitted exact deadline must use normal timeout")
    return {"request":over,"exact":exact,"omitted":omitted,"timed_out":expired,"final":await position(c)}


async def bytes_cap(_s,c):
    await setup(c,n=2)
    maximum=4096
    await limit(c,max_bytes=maximum)
    over=await reject(c,{"batch":1,"max_bytes":maximum+1,"expires":100_000_000})
    tiny=status(await next_request(c,{"batch":1,"max_bytes":1,"no_wait":True}))
    require(tiny=={"Status":"409","Description":"Message Size Exceeds MaxBytes",
                   "Nats-Pending-Messages":"1","Nats-Pending-Bytes":"1"},"separate per-record budget")
    require(await position(c)==[0,0,2,0,0],"too-small request retained both records")
    inbox=await sub(c)
    try:
        await c.publish(NEXT+C,encode({"batch":1,"max_bytes":maximum,"expires":500_000_000}),
                        reply=inbox.subject)
        m=await inbox.next_msg(timeout=1.6)
        charge=len(m.subject.encode())+len(m.reply.encode())+len(m.data)
        await good(m,1)
        done=status(await inbox.next_msg(timeout=1.6))
        require(done=={"Status":"409","Description":"Batch Completed","Nats-Pending-Messages":"0",
                       "Nats-Pending-Bytes":str(maximum-charge)},"accepted maximum keeps positive-byte completion")
    finally:
        await inbox.unsubscribe()
    capless=await stock_fetch(c,(2,))
    return {"request":over,"record_too_big":tiny["Description"],"normal_completion":done["Description"],
            "budget_after_count_is_exact":True,"omitted_budget":capless,"final":await position(c)}


async def precedence(_s,c):
    await setup(c,n=1)
    await limit(c,max_batch=2,max_expires=250_000_000,max_bytes=4096)
    order=[]
    for opts in [{"batch":3,"expires":350_000_000,"max_bytes":5000},
                 {"batch":2,"expires":350_000_000,"max_bytes":5000},
                 {"batch":2,"expires":250_000_000,"max_bytes":5000}]:
        order.append(await reject(c,opts))
    malformed=status(await next_request(c,{"batch":"not a number"}))
    require(malformed["Status"]=="400","malformed pulls remain a separate class")
    got=await good(await next_request(c,{"batch":1,"expires":100_000_000}),1)
    return {"precedence":order,"bad_input_status":malformed["Status"],"good":got,"final":await position(c)}


async def durations(_s,c):
    await setup(c,n=0)
    caps=[1_234_000,1_250_000_000,60_300_004_005,3_661_000_000_000,3_600_000_000_001]
    out=[]
    for i,cap in enumerate(caps):
        name=f"CAP{i}"
        await limit(c,name,max_expires=cap)
        denial=await reject(c,{"batch":1,"expires":cap+80_000_000},name)
        out.append({"limit_ns":cap,**denial})
    return {"formats":out}


async def waiting(_s,c):
    await setup(c,n=0)
    await limit(c,max_waiting=1)
    i=await sub(c)
    try:
        await c.publish(NEXT+C,b"",reply=i.subject)
        await subscription_barrier(c)
        async with asyncio.timeout(1.3):
            while (await position(c))[-1] != 1:
                await asyncio.sleep(.01)
        flag=await reject(c,{"batch":1,"expires":500_000_000})
        require(flag=={"Status":"409","Description":"Exceeded MaxWaiting"},"existing wait-queue bound")
        await send(c,1)
        got=await good(await i.next_msg(timeout=1.6),1)
    finally:
        await i.unsubscribe()
    await send(c,2)
    second=await stock_fetch(c,(2,))
    return {"ordinary_wait_bound":flag,"existing_waiter_received":got,"quota_reusable":second,"final":await position(c)}


async def chained(_s,c):
    await setup(c,n=2)
    await limit(c,max_batch=1)
    w=await c.jetstream().pull_subscribe_bind(consumer=C,stream=S)
    [first]=await w.fetch(1,timeout=1.1)
    require(first.metadata.sequence.stream==1 and first.data==BODY+b"\x01","ordinary first message")
    result=status(await c.request(first.reply,b"+NXT 2",timeout=1.6))
    require(await position(c)==[1,1,1,0,0],"ACK completes; denied continuation cannot consume a new record")
    second=await stock_fetch(c,(2,))
    return {"chained_pull":result,"resume":second,"final":await position(c)}


CASES={"batch":batch,"expires":expires,"bytes":bytes_cap,"precedence":precedence,"duration_format":durations,
       "waiting_unchanged":waiting,"ack_then_next":chained}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve();r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and not a.report.exists() and
            a.repeat>0 and version("nats-py")=="2.17.0","exact binaries and fresh report")
    d={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
       "fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for name in a.case or CASES:
            row={"round":n,"case":name}
            for label,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-ordinary-pull-limits-") as tmp:
                    try:
                        row[label]=await one(exe,CASES[name],Path(tmp))
                    except Exception as e:
                        row[label+"_error"]=(type(e).__name__+": "+str(e))[:205]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            d["rows"].append(row)
            print(n,name,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==d["rust_sha256"]),"binary unchanged")
    a.report.write_text(json.dumps(d,indent=2,ensure_ascii=False)+"\n")
    require(all(row["status"] in ("ORACLE_OK","MATCH") for row in d["rows"]),"comparison had nonmatching rows")


if __name__=="__main__":
    asyncio.run(main())
