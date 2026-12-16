#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify short historical delays and broker responsiveness with real clients."""
import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from public_api import require
from replay_original import GO, ack, consumer, event, one, pull, read, sha, stream, sub
import replay_original


async def short_gaps(_s,c):
    await stream(c)
    n=8
    for i in range(1,n+1):
        if i>1:
            await asyncio.sleep(.016)
        await event(c,i)
    await consumer(c)
    start,inbox=await pull(c,batch=n)
    rows=await read(inbox,range(1,n+1))
    times=[r[0].metadata.timestamp for r in rows]
    source=(times[-1]-times[0]).total_seconds()
    elapsed=rows[-1][1]-rows[0][1]
    require(.095 <= source <= .35 and rows[0][1]-start <= .225,"fixture deliberately short")
    # An idle 50-ms maintenance tick used as the only clock would
    # stretch seven 16-ms intervals to about 350ms. Measure the epoch
    # as a whole, allowing ordinary OS scheduling and timer jitter.
    require(source-.040 <= elapsed <= source+.105,
            f"paced short intervals: stored={source:.3f}s, delivered={elapsed:.3f}s")
    await ack(rows)
    return {"messages":n,"preserved_short_history":True},\
           {"stored_ms":round(source*1000),"delivered_ms":round(elapsed*1000)}


async def responsive(server,c):
    await stream(c)
    await event(c,1)
    await asyncio.sleep(.430)
    await event(c,2)
    await consumer(c)
    _,inbox=await pull(c,batch=2)
    first=await read(inbox,(1,))
    # While the next record is already paced, another ordinary Core
    # client can connect, subscribe and exchange a self-delivery.
    async def echo():
        async with server.connection() as unrelated:
            s=await sub(unrelated,"ordinary.echo")
            await unrelated.publish("ordinary.echo",b"connected")
            m=await s.next_msg(timeout=2)
            require(m.data==b"connected","independent ordinary Core echo")
            return time.monotonic()
    second,t=await asyncio.gather(read(inbox,(2,)),echo())
    delay=second[0][1]-first[0][1]
    require(delay>=.375 and (t-first[0][1]) <= .275 and t < second[0][1],
            "a historical timer must not stall ordinary Core traffic")
    await ack(first+second)
    return {"independent_core_completed_before_historical_message":True},\
           {"core_ms":round((t-first[0][1])*1000),"historic_ms":round(delay*1000)}


CHECKS={"short_gaps":short_gaps,"independent_core":responsive}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve(); r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and a.repeat>0
            and not a.report.exists(),"exact inputs")
    out={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"source_sha256":sha(__file__),
         "helper_sha256":sha(replay_original.__file__),"rows":[]}
    for turn in range(1,a.repeat+1):
        for label,test in CHECKS.items():
            row={"round":turn,"case":label}
            for side,b in (("go",g),("rust",r)):
                if b is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-replay-precision-") as d:
                    try:
                        row[side],row[side+"_timing"]=await one(b,test,Path(d))
                    except Exception as e:
                        row[side+"_error"]=(type(e).__name__+": "+str(e))[:180]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(turn,label,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"binary drift")
    a.report.write_text(json.dumps(out,indent=2)+"\n")
    require(all(r["status"] in ("ORACLE_OK","MATCH") for r in out["rows"]),"precision mismatches")


if __name__=="__main__":
    asyncio.run(main())
