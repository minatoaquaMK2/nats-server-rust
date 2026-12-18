#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Live log cadence of owned loopback Core route peers; no production probes."""
import argparse
import asyncio
from contextlib import contextmanager
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
import re
import signal
import socket
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.request import urlopen

import nats

GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
PHASE=re.compile(r"\[(ERR|DBG)\].*Error trying to connect to route \(attempt (\d+)\):")
LOCAL="127.0.0.1"


def need(p,message):
    if not p:
        raise AssertionError(message)


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def reserve():
    s=socket.socket()
    s.bind((LOCAL,0))
    return s


def port():
    with reserve() as held:
        return held.getsockname()[1]


class Node:
    def __init__(self, exe, root, *, name, route, peer=None, config=""):
        root.mkdir()
        self.exe,self.root=exe,root
        self.log=root/"server.log"
        self.conf=root/"server.conf"
        self.client,self.monitor=port(),port()
        self.process=None
        self.base=(f'host: "{LOCAL}"\nport: {self.client}\n'
                   f'http: "{LOCAL}:{self.monitor}"\nserver_name: {name}\n'
                   'no_system_account: true\ndebug: true\nlogtime: false\n'
                   f'cluster {{name: OPS, listen: "{LOCAL}:{route}", pool_size: -1, compression: off'
                   +(f', routes: ["nats-route://{LOCAL}:{peer}"]' if peer else '')+'}\n')
        self.replace(config)

    def replace(self,extra):
        tmp=self.root/"new.conf"
        tmp.write_text(self.base+extra)
        tmp.replace(self.conf)

    def start(self):
        with self.log.open("ab") as f:
            self.process=subprocess.Popen([self.exe,"-c",str(self.conf)],cwd=self.root,
                                          stdin=subprocess.DEVNULL,stdout=f,stderr=f)

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)

    def output(self):
        return self.log.read_text(errors="replace")

    def running(self):
        need(self.process and self.process.poll() is None,
             self.output().splitlines()[-1] if self.log.exists() and self.output().splitlines() else "child exited")

    def routes(self):
        try:
            with urlopen(f"http://{LOCAL}:{self.monitor}/routez?subs=1",timeout=.22) as r:
                return json.load(r)["routes"] or []
        except OSError:
            return []


async def wait(fn,what,seconds=16):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        seen=fn()
        if seen is not None:
            return seen
        await asyncio.sleep(.035)
    raise TimeoutError(what)


def ladder(log):
    return [(int(n),level) for level,n in PHASE.findall(log)]


def attempts(node,offset,wanted):
    node.running()
    items=ladder(node.output()[offset:])
    return items[:wanted] if len(items)>=wanted else None


def cadence(items,period, *, first=None):
    numbers=[n for n,_ in items]
    # Constrain full physical attempt sequence, not just visible errors.
    need(numbers==list(range(numbers[0],numbers[0]+len(numbers))),
         f"nonconsecutive TCP attempt observations: {items!r}")
    if first is not None:
        need(numbers[0]==first,f"attempt epochs did not start at {first}: {items!r}")
    want=["ERR" if n==1 or n%period==0 else "DBG" for n in numbers]
    need([level for _,level in items]==want,f"period {period}: {items!r}, expected {want!r}")


async def client(node):
    async def ignored(_): pass
    for _ in range(70):
        node.running()
        try:
            return await nats.connect(f"nats://{LOCAL}:{node.client}",allow_reconnect=False,
                                      connect_timeout=.14,error_cb=ignored)
        except (OSError,nats.errors.Error):
            await asyncio.sleep(.04)
    raise TimeoutError("Core listener not ready")


async def wait_route(node,subscribed):
    def ready():
        node.running()
        view=node.routes()
        if len(view)==1 and (not subscribed or view[0]["subscriptions"]>=1):
            return True
        return None
    await wait(ready,"ordinary route and propagated subscription",seconds=8)


async def exchange(left,existing,right,binary):
    fresh=await client(right)
    try:
        async def reply(m):
            await fresh.publish(m.reply,m.data)
        handler=await fresh.subscribe("ops.route.probe",cb=reply)
        await wait_route(left,True)
        response=await existing.request("ops.route.probe",binary,timeout=2)
        need(response.data==binary,"actual routed Core request/reply")
        await handler.unsubscribe()
        await fresh.flush()
        # Never confuse a prior route interest with post-restart readiness.
        def no_interest():
            rows=left.routes()
            return True if len(rows)==1 and rows[0]["subscriptions"]==0 else None
        await wait(no_interest,"remote UNSUB propagated",seconds=4)
    finally:
        await fresh.close()


def settings(initial,reconnect):
    return f"connect_error_reports: {initial}\nreconnect_error_reports: {reconnect}\n"


async def scenario(exe,root,kind):
    missing=reserve()
    origin=peer=None
    connection=None
    route_port=missing.getsockname()[1]
    try:
        origin=Node(exe,root/"source",name="source",route=port(),peer=route_port,
                    config="" if kind=="defaults" else settings(3,2))
        peer=Node(exe,root/"peer",name="neighbor",route=route_port)
        origin.start()
        connection=await client(origin)
        startup=await wait(lambda:attempts(origin,0,4),"first four refused TCP dials")
        cadence(startup,3600 if kind=="defaults" else 3,first=1)
        result={"startup":[sev for _,sev in startup],"reload":None}
        if kind!="defaults":
            cutoff=len(origin.output())
            before=ladder(origin.output())[-1][0]
            origin.replace(settings(2,3))
            origin.process.send_signal(signal.SIGHUP)
            def after_reload():
                origin.running()
                log=origin.output()[cutoff:]
                marker="Reloaded: reconnect_error_reports = 3"
                found=log.find(marker)
                if found>=0:
                    frames=ladder(log[found+len(marker):])
                    if len(frames)>=4:
                        return frames[:4]
                return None
            after=await wait(after_reload,"live config reload and four more physical retries")
            need(after[0][0]>before,"reload reset the ongoing attempt count")
            # First racing attempt may have read the prior configuration
            # while the notice was emitted. Score subsequent observations.
            cadence(after[1:],2)
            result["reload"]={"preserved_count":True,"new_cadence":True}
            await connection.flush(timeout=1)
        missing.close()
        peer.start()
        await exchange(origin,connection,peer,b"initial binary\x00reply")
        offset=len(origin.output())
        peer.stop()
        broken=await wait(lambda:attempts(origin,offset,4),"four ordinary reconnect failures")
        cadence(broken,1 if kind=="defaults" else 3,first=1)
        peer.start()
        await exchange(origin,connection,peer,b"second binary\x00reply")
        result["reconnect"]=[sev for _,sev in broken]
        result["existing_client_survived"]=True
        result["routed_roundtrips"]=2
        return result
    finally:
        missing.close()
        if connection:
            await connection.close()
        if origin:
            origin.stop()
        if peer:
            peer.stop()


CASES={"defaults":"defaults","reload_and_reconnect":"reload_and_reconnect"}


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go",type=Path,required=True)
    p.add_argument("--rust",type=Path)
    p.add_argument("--case",choices=CASES,action="append")
    p.add_argument("--repeat",type=int,default=1)
    p.add_argument("--report",type=Path,required=True)
    a=p.parse_args()
    g=a.go.resolve(strict=True)
    r=a.rust.resolve(strict=True) if a.rust else None
    need(sha(g)==GO and (r is None or sha(r)!=GO) and not a.report.exists() and a.repeat>0
         and version("nats-py")=="2.17.0","expected pinned Go, official client and fresh output")
    out={"go_sha256":GO,"rust_sha256":sha(r) if r else None,"nats_py":version("nats-py"),
         "fixture_sha256":sha(__file__),"rows":[]}
    for n in range(1,a.repeat+1):
        for case in a.case or CASES:
            row={"round":n,"case":case}
            for key,exe in (("go",g),("rust",r)):
                if exe is None or "go_error" in row:
                    break
                with TemporaryDirectory(prefix="nats-route-report-") as d:
                    try:
                        async with asyncio.timeout(30):
                            row[key]=await scenario(exe,Path(d),case)
                    except Exception as e:
                        row[key+"_error"]=type(e).__name__+": "+str(e)[:220]
            row["status"]=("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                          "CANDIDATE_ERROR" if "rust_error" in row else
                          "MATCH" if row["go"]==row["rust"] else "DIFFERENT")
            out["rows"].append(row)
            print(n,case,row["status"],row.get("go_error",""),row.get("rust_error",""),flush=True)
    need(sha(g)==GO and (r is None or sha(r)==out["rust_sha256"]),"executables changed")
    with a.report.open("x") as f:
        f.write(json.dumps(out,indent=2)+"\n")
    need(all(row["status"] in ("MATCH","ORACLE_OK") for row in out["rows"]),"logging behavior mismatch")


if __name__=="__main__":
    asyncio.run(main())
