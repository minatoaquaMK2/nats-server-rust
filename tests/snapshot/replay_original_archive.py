#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Round trip the native public archive with an ordinary original-policy durable."""
import argparse
import asyncio
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from public_api import API, Server, begin, request, require, snapshot, upload
from replay_original import C, S, TOPIC, ack, consumer, pace, prepare, pull, read, sha, sub
import replay_original


async def roundtrip(exe, folder):
    source=Server(exe,folder/"source")
    dest=Server(exe,folder/"dest")
    source.start()
    try:
        async with source.connection() as c:
            await prepare(c,file=True)
            # An ordinary extra record makes the compressed archive span
            # multiple chunks. It is intentionally left unread throughout.
            data=hashlib.shake_256(b"native-replay-archive-fixture").digest(12_288)
            a=await c.jetstream().publish(TOPIC,data)
            require(a.seq==4,"binary archive witness")
            await consumer(c)
            _,i=await pull(c)
            await ack(await read(i,(1,)))
            r=await sub(c)
            unavailable=await request(c,API+"SNAPSHOT."+S,
                {"deliver_subject":r.subject,"archive_format":"go-v2.15.4"},"stream_snapshot")
            require(unavailable.get("error",{}).get("err_code")==10063,"portable profile remains unavailable")
            await r.unsubscribe()
            meta,raw,_=await snapshot(c,S)
            require(raw.startswith(b"NRJSNP01"),"native format selected for original replay durable")
        dest.start()
        async with dest.connection() as c:
            finish=await upload(c,await begin(c,meta),raw)
            require("error" not in finish,finish.get("error"))
            # Exercise the running public restore path (not only open()).
            d=await c.jetstream().consumer_info(S,C)
            require((d.config.replay_policy,d.ack_floor.stream_seq,d.num_pending)==("original",1,3),
                    "archived replay configuration and cursor")
            at,i=await pull(c,batch=2)
            recovered=await read(i,(2,3))
            timing=pace(recovered,start=at)
            await ack(recovered)
            d=await c.jetstream().consumer_info(S,C)
            require((d.ack_floor.stream_seq,d.num_pending)==(3,1),"new ACKs and unread witness")
        return {"format":"native-v1","restored_original":True,"resumed":[2,3],"kept_witness":True,
                "explicit_portable_error":10063},timing
    finally:
        for s in (source,dest):
            s.stop()


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust",type=Path,required=True)
    p.add_argument("--report",type=Path,required=True)
    p.add_argument("--repeat",type=int,default=3)
    a=p.parse_args()
    r=a.rust.resolve()
    require(not a.report.exists() and a.repeat>0 and version("nats-py")=="2.17.0","new report and pinned client")
    d={"rust_sha256":sha(r),"source_sha256":sha(__file__),"helper_sha256":sha(replay_original.__file__),
       "nats_py":version("nats-py"),"rows":[]}
    for n in range(1,a.repeat+1):
        row={"round":n}
        with TemporaryDirectory(prefix="nats-replay-native-archive-") as folder:
            try:
                async with asyncio.timeout(13):
                    row["observed"],row["timing"]=await roundtrip(r,Path(folder))
                row["status"]="PASS"
            except Exception as e:
                row["status"]="ERROR"
                row["error"]=(type(e).__name__+": "+str(e))[:180]
        d["rows"].append(row)
        print(n,row["status"],row.get("error",""),flush=True)
    require(sha(r)==d["rust_sha256"],"binary drift")
    a.report.write_text(json.dumps(d,indent=2)+"\n")
    require(all(row["status"]=="PASS" for row in d["rows"]),"native restore regression")


if __name__=="__main__":
    asyncio.run(main())
