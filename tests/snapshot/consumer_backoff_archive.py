#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Standalone BackOff native archive and explicit portability boundary."""
import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from consumer_backoff import BODY,S,configure,fetch,info,interval,ns,payload,seed,stream
from public_api import API, Server, begin, request, require, snapshot, upload
from recovered_pause import sha, sub
from importlib.metadata import version


async def one(bin,folder):
    src, dst = Server(bin,folder/"from"), Server(bin,folder/"to")
    src.start()
    try:
        async with src.connection() as c:
            await stream(c)
            await seed(c,BODY)
            created=await configure(c,backoff=[.23,6.6],max_deliver=-1)
            require("error" not in created,created.get("error"))
            w=await sub(c)
            payload(await fetch(c,w),1,1)
            attempt2=payload(await fetch(c,w),1,2)
            target=await sub(c)
            refused=await request(c,API+"SNAPSHOT."+S,
                {"deliver_subject":target.subject,"archive_format":"go-v2.15.4"},"stream_snapshot")
            require(refused["error"]["err_code"]==10063,"explicit portable Go format unsupported")
            await target.unsubscribe()
            meta,archive,_=await snapshot(c,S)
            require(archive.startswith(b"NRJSNP01"),"default chooses honest native format")
        dst.start()
        async with dst.connection() as c:
            accepted=await upload(c,await begin(c,meta),archive)
            require("error" not in accepted,accepted.get("error"))
        dst.stop(hard=True); dst.start()
        async with dst.connection() as c:
            state=await info(c)
            require(state["config"]["backoff"]==[ns(.23),ns(6.6)] and state["num_ack_pending"]==1,
                    "native archive preserved schedule and one pending record")
            x=await sub(c)
            # The archive itself can take a few seconds to cross its
            # local per-chunk ACKs; use a longer second retry interval so
            # the restored deadline is still observable, not already due.
            m=await fetch(c,x,wait=8)
            observed=payload(m,1,3)
            interval(observed-attempt2,6.6,"native archive restored attempt-2 deadline")
            await m.ack_sync(timeout=2)
            state=await info(c)
            require(state["num_ack_pending"]==0 and state["ack_floor"]["stream_seq"]==1,"native archive ACK")
        return {"receipt_boundary":"terminal_restore_ack_then_sigkill","default":"native-v1",
                "explicit_go_error":10063,"attempt_after_restore":3,"ack_floor":1}
    finally:
        for process in (src,dst):
            process.stop()


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust",type=Path,required=True)
    p.add_argument("--report",type=Path,required=True)
    p.add_argument("--repeat",type=int,default=1)
    a=p.parse_args()
    require(a.repeat>0 and not a.report.exists(),"fresh report and positive rounds")
    exe=a.rust.resolve()
    result={"rust_sha256":sha(exe),"nats_py":version("nats-py"),"fixture_sha256":sha(__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        with TemporaryDirectory(prefix="nats-backoff-archive-") as d:
            row={"round":n}
            try:
                async with asyncio.timeout(18):
                    row["observed"]=await one(exe,Path(d))
                row["status"]="PASS"
            except Exception as exc:
                row["status"]="ERROR"
                row["error"]=type(exc).__name__+": "+str(exc)[:225]
        print(n,row["status"],row.get("error",""),flush=True)
        result["rows"].append(row)
    require(sha(exe)==result["rust_sha256"],"candidate changed")
    a.report.write_text(json.dumps(result,indent=2)+"\n")
    require(all(x["status"]=="PASS" for x in result["rows"]),"archive check failed")


if __name__ == "__main__":
    asyncio.run(main())
