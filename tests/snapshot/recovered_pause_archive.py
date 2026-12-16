#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Pause deadline survives public snapshot, explicit restore ACK and crash."""
import argparse
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from recovered_pause import GO, STREAM, sha, stamp, setup, info, change, message, sub, enqueue, quiet
from public_api import Server, snapshot, begin, upload, require
import public_api
import recovered_pause
from importlib.metadata import version


async def verify(source, target, folder, native):
    left, right = Server(source,folder/"source"),Server(target,folder/"target")
    left.start()
    try:
        until = stamp()
        async with left.connection() as c:
            await setup(c,until=until)
            i=await info(c)
            require(i["paused"] and i["num_pending"]==2,"fixture not paused")
            meta, archive, _ = await snapshot(c,STREAM,archive_format="native-v1" if native else None)
        magic = b"NRJSNP01" if native else b"\xff\x06\x00\x00S2sTwO"
        require(archive.startswith(magic),"unexpected archive dialect")
        right.start()
        async with right.connection() as c:
            done=await upload(c,await begin(c,meta),archive)
            require("error" not in done,"restore not confirmed")
        right.stop(hard=True)
        right.start()
        async with right.connection() as c:
            i=await info(c)
            require(i["paused"] and i["config"]["pause_until"]==until,"deadline missing after restore")
            require(i["num_pending"]==2 and i["num_waiting"]==0,"restored pause positions")
            inbox=await sub(c)
            await enqueue(c,inbox)
            await quiet(inbox)
            await change(c)
            await message(inbox,1)
            require((await info(c))["ack_floor"]["stream_seq"]==1,"first ACK after explicit resume")
        return {"absolute_deadline_retained":True,"paused_after_sigkill":True,"initial_pending":2,
                "after_resume":1,"ack_floor":1,"format":"native-v1" if native else "go-framed"}
    finally:
        for s in (left,right):
            s.stop()


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve()
    r=a.rust.resolve() if a.rust else None
    require(sha(g)==GO and (r is None or sha(r)!=GO) and a.repeat>0 and not a.report.exists(),
            "pinned inputs and new output path required")
    result={"go_sha256":GO,"rust_sha256":sha(r) if r else None,
            "tools":{"fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),
            "pause_sha256":sha(recovered_pause.__file__),"nats_py":version("nats-py")},"rows":[]}
    modes={"GG":(g,g,False)}
    if r:
        modes.update({"GR":(g,r,False),"RG":(r,g,False),"RR":(r,r,False),"RR-native":(r,r,True)})
    for n in range(1,a.repeat+1):
        for label,(src,dst,native) in modes.items():
            row={"round":n,"topology":label}
            try:
                with TemporaryDirectory(prefix="nats-paused-archive-") as folder:
                    async with asyncio.timeout(14):
                        row["observed"]=await verify(src,dst,Path(folder),native)
                row["status"]="PASS"
            except Exception as exc:
                row["status"]="ORACLE_ERROR" if label=="GG" else "ERROR"
                row["error"]=type(exc).__name__+": "+str(exc)[:224]
            result["rows"].append(row)
            print(n,label,row["status"],row.get("error",""),flush=True)
    require(sha(g)==GO and (r is None or sha(r)==result["rust_sha256"]),"inputs changed")
    a.report.write_text(json.dumps(result,indent=2)+"\n")
    require(all(row["status"]=="PASS" for row in result["rows"]),"archive scope not green")


if __name__ == "__main__":
    asyncio.run(main())
