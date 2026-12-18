#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the startup log cadence is shared by explicit leaf/gateway dials."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from route_failure_reports import GO, LOCAL, Node, cadence, client, need, port, reserve, settings, sha, wait
import route_failure_reports

CASES={"leaf_startup":"leaf","gateway_startup":"gateway"}


async def scenario(exe,root,topology):
    with reserve() as missing:
        peer=missing.getsockname()[1]
        n=Node(exe,root/"dialer",name="dialer",route=port())
        base=n.base.split("cluster {",1)[0]
        if topology=="leaf":
            base+=f'leafnodes {{ remotes: [{{url: "nats://{LOCAL}:{peer}"}}] }}\n'
            name="leafnode"
        else:
            base+=(f'gateway {{name: A, listen: "{LOCAL}:{port()}", '
                   f'gateways: [{{name: B, urls: ["nats://{LOCAL}:{peer}"]}}]}}\n')
            name="gateway"
        n.base=base
        n.replace(settings(3,2))
        event=re.compile(r"\[(ERR|DBG)\].*Error .*?\b"+name+r"\b.*?\(attempt (\d+)\):")
        connection=None
        n.start()
        try:
            connection=await client(n)
            def completed():
                n.running()
                rows=[(int(number),level) for level,number in event.findall(n.output())]
                return rows[:4] if len(rows)>=4 else None
            observed=await wait(completed,f"{topology} first four TCP dial failures")
            cadence(observed,3,first=1)
            await connection.flush(timeout=1.5)
            return {"startup":[v for _,v in observed],"core_client":"alive"}
        finally:
            if connection is not None:
                await connection.close()
            n.stop()


async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go",type=Path,required=True)
    parser.add_argument("--rust",type=Path)
    parser.add_argument("--repeat",type=int,default=1)
    parser.add_argument("--report",type=Path,required=True)
    a=parser.parse_args()
    g=a.go.resolve(strict=True)
    r=a.rust.resolve(strict=True) if a.rust else None
    need(sha(g)==GO and (r is None or sha(r)!=GO) and a.repeat>0 and not a.report.exists()
         and version("nats-py")=="2.17.0","pinned baseline/client and fresh report")
    out={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
         "fixture_sha256":sha(__file__),"helper_sha256":sha(route_failure_reports.__file__),"rows":[]}
    for i in range(1,a.repeat+1):
        for key,kind in CASES.items():
            row={"round":i,"case":key}
            for side,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                try:
                    with TemporaryDirectory(prefix="nats-report-edge-") as d:
                        async with asyncio.timeout(20):
                            row[side]=await scenario(exe,Path(d),kind)
                except Exception as exc:
                    row[side+"_error"]=type(exc).__name__+": "+str(exc)[:220]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                           "CANDIDATE_ERROR" if "rust_error" in row else
                           "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(i,key,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    need(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"executables changed")
    with a.report.open("x") as f:
        f.write(json.dumps(out,indent=2)+"\n")
    need(all(r["status"] in ("MATCH","ORACLE_OK") for r in out["rows"]),"edge dial log comparison failed")


if __name__=="__main__":
    asyncio.run(main())
