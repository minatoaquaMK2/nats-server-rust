#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Genuine pinned stock Go, three private loopback servers, ordinary API only."""
from __future__ import annotations
import argparse
import asyncio
import contextlib
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile

import nats
from nats.errors import Error as NatsError
from nats.js import api, errors

STOCK_SHA="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
GO_PIN="0045630c9d65e23d6173642b071d4c5d78d0de87"
S="MANAGEDR3"
D="DURABLE_R3"
SUB="fixture.command"
L=("MANAGED-GO-0","MANAGED-GO-1","MANAGED-GO-2")
DATA=(b"\0first-ack\xff", b"\xffoutstanding\x00", b"\x10not-delivered\x00")
SUBJ=f"$JS.API.CONSUMER.INFO.{S}.{D}"
ACCOUNT="MANAGEDLAB"
T="io.nats.jetstream.api.v1.consumer_info_response"

def need(ok, why):
    if not ok: raise AssertionError(why)
def eq(found, expected, what):
    need(found==expected,f"{what}: observed {found!r}, expected {expected!r}")
def digest(path):
    with Path(path).open("rb") as f:return hashlib.file_digest(f,"sha256").hexdigest()

class Cluster:
    def __init__(self,bin_path,d):
        self.bin=bin_path
        self.root=Path(d)
        self.holders=[self.reserve() for _ in range(6)]
        ports=[x.getsockname()[1] for x in self.holders]
        self.clients=ports[:3]; self.routes=ports[3:]
        self.servers=[None]*3
        self.log_streams=[]
    @staticmethod
    def reserve():
        s=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
        s.bind(("127.0.0.1",0));return s
    def start(self,i):
        self.holders[i].close();self.holders[i+3].close()
        cfg=self.root/f"node-{i}.conf"
        rem=", ".join(f'"nats-route://127.0.0.1:{p}"' for j,p in enumerate(self.routes) if j!=i)
        cfg.write_text(f'''
listen: "127.0.0.1:{self.clients[i]}"
server_name: {L[i]}
system_account: SYS
jetstream {{ store_dir: "{self.root}/store-{i}", max_file_store: 64MB, max_mem_store: 8MB }}
cluster {{
 name: LOCAL-MANAGED-FIXTURE
 listen: "127.0.0.1:{self.routes[i]}"
 pool_size: -1
 routes: [{rem}]
}}
accounts {{
 SYS {{ users: [{{user: sys_local, password: fixture}}] }}
 {ACCOUNT} {{ jetstream: enabled, users:[{{user: app_local, password: fixture}}] }}
}}
''')
        log=(self.root/f"node-{i}.log").open("ab")
        self.log_streams.append(log)
        self.servers[i]=subprocess.Popen([self.bin,"-c",cfg],cwd=self.root,stdin=subprocess.DEVNULL,stdout=log,stderr=log)
    def kill(self,i):
        p=self.servers[i]
        if p is not None and p.poll() is None:
            p.kill()
            p.wait(timeout=4)
    def close(self):
        for i in range(3):self.kill(i)
        for s in self.holders:s.close()
        for f in self.log_streams:f.close()
    async def conn(self,i):
        async def ignore(_):pass
        return await nats.connect(f"nats://127.0.0.1:{self.clients[i]}",user="app_local",password="fixture",
                 connect_timeout=0.4,max_reconnect_attempts=0,allow_reconnect=False,error_cb=ignore)

def shape(info):
    return {k:info[k] for k in ("num_ack_pending","num_redelivered","num_waiting","num_pending")} | {
        "delivered":[info["delivered"]["consumer_seq"],info["delivered"]["stream_seq"]],
        "ack_floor":[info["ack_floor"]["consumer_seq"],info["ack_floor"]["stream_seq"]],
    }

async def raw_info(nc):
    r=await nc.request(SUBJ,b"",timeout=1.5)
    body=json.loads(r.data)
    need(not body.get("error"),f"official API error {body.get('error')}")
    eq(body["type"],T,"actual public type")
    eq((body["stream_name"],body["name"]),(S,D),"actual durable name")
    eq(body["config"]["ack_policy"],"explicit","explicit ack durable")
    eq(body["config"]["num_replicas"],3,"actual durable replica count")
    return body

async def eventually(f, predicate=lambda _:True,*, secs=13, label="condition"):
    deadline=asyncio.get_running_loop().time()+secs
    latest=None
    while asyncio.get_running_loop().time()<deadline:
        try:
            latest=await f()
            if predicate(latest): return latest
        except (OSError,NatsError) as exc:
            latest=repr(exc)
        await asyncio.sleep(.15)
    raise AssertionError(f"{label} did not converge: {latest!r}")

async def scenario(binary):
    with tempfile.TemporaryDirectory(prefix="official-go-consumer-info-local-") as directory:
        c=Cluster(binary,directory)
        conns=[]
        try:
            for i in range(3): c.start(i)
            for i in range(3):conns.append(await eventually(lambda i=i:c.conn(i),label=f"fresh connection {i}"))
            master=conns[0].jetstream(timeout=2)
            await eventually(lambda:master.add_stream(config=api.StreamConfig(name=S,subjects=[SUB],
                     storage=api.StorageType.FILE,num_replicas=3)),label="official GO File R3 placement")
            await eventually(lambda:master.add_consumer(S,api.ConsumerConfig(name=D,durable_name=D,
                     ack_policy=api.AckPolicy.EXPLICIT,ack_wait=120,num_replicas=3)),label="official R3 pull/durable placement")
            base=await eventually(lambda:raw_info(conns[0]),lambda x:bool(x["cluster"].get("leader"))
                          and len(x["cluster"].get("replicas",[]))==2,label="official consumer info")
            gone=L.index(base["cluster"]["leader"])
            survivor=next(i for i in range(3) if i!=gone)
            nc=conns[survivor]
            js=nc.jetstream(timeout=2.5)
            sub=await js.pull_subscribe_bind(D,S)
            for seq,b in enumerate(DATA,1):
                a=await js.publish(SUB,b,headers={"Fixture-Mark":str(seq)})
                eq((a.seq,a.stream),(seq,S),"official public stream puback")
            first=(await sub.fetch(1,timeout=3))[0]
            eq((first.data,first.metadata.sequence.stream),(DATA[0],1),"first acknowledged payload")
            await first.ack_sync(timeout=3)
            second=(await sub.fetch(1,timeout=3))[0]
            eq((second.data,second.metadata.sequence.stream),(DATA[1],2),"second outstanding payload")
            baseline={"num_ack_pending":1,"num_redelivered":0,"num_waiting":0,"num_pending":1,"delivered":[2,2],"ack_floor":[1,1]}
            before=await eventually(lambda:raw_info(nc),lambda x:shape(x)==baseline,label="outstanding and unsent counters")
            eq(before["cluster"]["leader"],L[gone],"actual current original candidate to stop")
            group=before["cluster"]["raft_group"]
            need(group.startswith("C-R3F-"),f"non-file replica group {group!r}")
            c.kill(gone)
            after=await eventually(lambda:raw_info(nc),lambda x:bool(x["cluster"].get("leader"))
                      and x["cluster"]["leader"]!=L[gone] and shape(x)==baseline,secs=20,label="official Go failover preserves actual durable cursor")
            eq(after["config"],before["config"],"committed official config across leader failure")
            eq(after["created"],before["created"],"durable identity at Go leader change")
            eq(after["cluster"]["raft_group"],group,"same actual consumer group after failure")
            await second.ack_sync(timeout=4)
            third=(await sub.fetch(1,timeout=4))[0]
            eq((third.data,third.metadata.sequence.stream,third.headers["Fixture-Mark"]),(DATA[2],3,"3"),
               "same next unseen record after actual Go leader replacement")
            await third.ack_sync(timeout=4)
            drained={"num_ack_pending":0,"num_redelivered":0,"num_waiting":0,"num_pending":0,"delivered":[3,3],"ack_floor":[3,3]}
            terminal=await eventually(lambda:raw_info(nc),lambda x:shape(x)==drained,label="Go ACK drains replicated durable")
            c.start(gone)
            rejoin=await eventually(lambda:raw_info(nc),lambda x:shape(x)==drained and any(
                s.get("name")==L[gone] and s.get("current") and not s.get("offline") for s in x["cluster"].get("replicas",[])),
                label="official stale replica rejoined via normal route")
            # Read ordinary public no fabricated, retain logical shape only.
            return {"consumer_raft_group":group,"original_go_leader":L[gone],"actual_new_go_leader":after["cluster"]["leader"],
                    "before":shape(before),"after":shape(after),"after_acks":shape(terminal),"rejoined":shape(rejoin),
                    "type":before["type"],"config_unchanged_across_replacement":True,"created_unchanged_across_replacement":True,
                    "public_nums_exact":True,"old_message_ack_works_after_leader_loss":True}
        finally:
            for nc in conns:
                with contextlib.suppress(Exception): await nc.close()
            c.close()

async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("go",type=Path)
    p.add_argument("report",type=Path)
    p.add_argument("--repeat",type=int,default=3)
    a=p.parse_args()
    binary=a.go.resolve()
    eq(digest(binary),STOCK_SHA,"frozen official v2.15.4 executor")
    eq(importlib.metadata.version("nats-py"),"2.17.0","ordinary official client dependency")
    need(a.repeat>0,"positive repetitions")
    results=[]
    for _ in range(a.repeat):
        r=await scenario(binary)
        results.append(r)
        print(json.dumps(r,sort_keys=True),flush=True)
    eq(digest(binary),STOCK_SHA,"unchanged binary")
    a.report.write_text(json.dumps({"go_pinned_commit":GO_PIN,"go_sha256":STOCK_SHA,
                   "official_nats_py":"2.17.0","all_stock_go_passes":len(results),"mixed_runtime_gate":"not run",
                   "all_go_results":results},indent=2,sort_keys=True)+"\n")

if __name__=="__main__":asyncio.run(main())
