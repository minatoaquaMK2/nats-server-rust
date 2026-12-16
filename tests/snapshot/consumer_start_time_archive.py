#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Native public backup and restore of a durable time-selected cursor."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from consumer_start_time import S,info,make,put,record_time,stream,want
from public_api import API,Server,begin,request,require,snapshot,upload
from recovered_pause import sha,sub


async def one(exe,folder):
    src,dst=Server(exe,folder/"source"),Server(exe,folder/"destination")
    src.start()
    try:
        async with src.connection() as c:
            await stream(c)
            for i,subject in enumerate(("east","west","south","north"),1):
                await put(c,subject,i)
            at=await record_time(c,2)
            created=await make(c,"RECOVERY",at)
            require("error" not in created,created.get("error"))
            await want(c,"RECOVERY","west",2,pending=2)
            receiver=await sub(c)
            no=await request(c,API+"SNAPSHOT."+S,
                {"deliver_subject":receiver.subject,"archive_format":"go-v2.15.4"},"stream_snapshot")
            require(no.get("error",{}).get("err_code")==10063,"unsupported portable durable profile")
            await receiver.unsubscribe()
            meta,raw,_=await snapshot(c,S)
            require(raw.startswith(b"NRJSNP01"),"ordinary format selection uses recorded native bytes")
        dst.start()
        async with dst.connection() as c:
            applied=await upload(c,await begin(c,meta),raw)
            require("error" not in applied,applied.get("error"))
        dst.stop(hard=True);dst.start()
        async with dst.connection() as c:
            before=await info(c,"RECOVERY")
            require(before["config"]["opt_start_time"]==at and before["ack_floor"]["stream_seq"]==2,
                    "terminal restore ACK durable across abrupt restart")
            picked=await want(c,"RECOVERY","south",3,pending=1)
        return {"format":"native-v1","portable_error":10063,
                "opt_start_time_preserved":True,"ack_floor":2,"first_after_restore":picked}
    finally:
        for s in (src,dst):
            s.stop()


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust",type=Path,required=True)
    p.add_argument("--report",type=Path,required=True)
    p.add_argument("--rounds",type=int,default=3)
    a=p.parse_args()
    require(a.rounds>0 and not a.report.exists(),"fresh report and positive rounds")
    exe=a.rust.resolve()
    report={"rust_sha256":sha(exe),"script_sha256":sha(__file__),"nats_py":version("nats-py"),"rows":[]}
    for n in range(1,a.rounds+1):
        row={"round":n}
        with TemporaryDirectory(prefix="nats-start-time-archive-") as d:
            try:
                async with asyncio.timeout(15):
                    row["observed"]=await one(exe,Path(d))
                row["status"]="PASS"
            except Exception as e:
                row["status"]="ERROR"
                row["error"]=type(e).__name__+": "+str(e)[:186]
        print(n,row["status"],row.get("error",""),flush=True)
        report["rows"].append(row)
    require(sha(exe)==report["rust_sha256"],"server changed")
    a.report.write_text(json.dumps(report,indent=2)+"\n")
    require(all(row["status"]=="PASS" for row in report["rows"]),"archive scope failed")

if __name__=="__main__":
    asyncio.run(main())
