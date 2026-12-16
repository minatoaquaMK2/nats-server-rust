#!/usr/bin/env python3
"""Test the opt-in backend via the original credentialed full broker, not the lightweight entrance."""
from __future__ import annotations
import argparse
import asyncio
from contextlib import ExitStack, asynccontextmanager
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time

import nats
from nats.errors import Error as ClientError, NoServersError, TimeoutError as ClientTimeout, NoRespondersError
from nats.js import api, errors

ROOT=Path(__file__).resolve().parent
VOTERS=(1,2,3)
OPEN="949610b8add14d9509fcdfa52089da21144272d4"
PRIVATE="confined-test-password"
DATA1=b"\x00\xffleader-first"
DATA2=b"\x02still-unacked"
DATA3=b"\x03resume-next"
META1={"Nats-Msg-Id":"stable-native-full-one","Ordinal":"1"}


def need(ok,note):
    if not ok:raise AssertionError(note)
def same(got,want,note=""):
    need(got==want,f"{note}: expected {want!r}; got {got!r}")
    return got
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()

def wait(check,why,seconds=10):
    until=time.monotonic()+seconds
    last=None
    while time.monotonic()<until:
        try:
            status=check()
            if status:return status
        except (OSError, KeyError, ValueError, TypeError) as e:
            last=str(e)
        time.sleep(.02)
    raise TimeoutError(why+(f": {last}" if last else ""))

def ports(count):
    with ExitStack() as s:
        handles=[s.enter_context(socket.socket()) for _ in range(count)]
        for h in handles:h.bind(("127.0.0.1",0))
        return [h.getsockname()[1] for h in handles]


class Full:
    def __init__(self,root,binary,keygen):
        self.root,self.binary=root,binary
        p=ports(6)
        self.nats=dict(zip(VOTERS,p[:3],strict=True))
        self.peers=dict(zip(VOTERS,p[3:],strict=True))
        self.jobs={}
        self.members=[]
        self.group=list(os.urandom(16))
        for k in VOTERS:
            keys=json.loads(subprocess.check_output([keygen],timeout=4))
            seed=root/f"node-{k}.seed"
            with os.fdopen(os.open(seed,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w") as f:f.write(keys["seed"])
            self.members.append({"id":k,"name":f"NODE{k}","peer":f"127.0.0.1:{self.peers[k]}",
                                 "public_key":keys["public"]})
            self.write_config(k)
    def base(self,k):return self.root/f"state-{k}"
    def replica(self,k):return self.base(k)/"native-js-openraft-v1"
    def write_config(self,k):
        f=self.root/f"node-{k}.conf"
        f.write_text(f'''
server_name: NODE{k}
host: 127.0.0.1
port: {self.nats[k]}
jetstream {{ store_dir: "{self.base(k)}" }}
accounts {{
 JET: {{
  jetstream: enabled
  users: [{{user: fixture, password: "{PRIVATE}"}},{{user: watcher, password: "{PRIVATE}"}}]
 }}
 OTHER: {{
  users: [{{user: outside, password: "{PRIVATE}"}}]
 }}
}}
''')
        return f
    def start(self,k):
        fresh=not self.replica(k).exists()
        lab=self.root/f"node-{k}.json"
        lab.write_text(json.dumps({"backend":"openraft","account":"JET","node":k,"group":self.group,
                    "cluster":"NativeOpenRaft","fresh":fresh,"seed":str(self.root/f"node-{k}.seed"),
                    "members":self.members}))
        env=dict(os.environ,NATS_RUST_EXPERIMENTAL_RAFT_CONFIG=str(lab))
        with (self.root/f"log-{k}.txt").open("ab") as log:
            self.jobs[k]=subprocess.Popen([self.binary,"-c",self.write_config(k)],env=env,
                        cwd=self.root,stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
        def ready():
            if self.jobs[k].poll() is not None:
                raise AssertionError((k,"unexpected broker exit",self.logs()))
            with socket.create_connection(("127.0.0.1",self.nats[k]),timeout=.25) as s:
                return s.recv(4096).startswith(b"INFO ")
        wait(ready,f"broker {k} starts")
    def kill(self,k):
        proc=self.jobs.pop(k)
        same(proc.poll(),None,"controlled live process")
        proc.kill();same(proc.wait(4),-9,"kernel SIGKILL")
    def close(self):
        for _,p in self.jobs.items():
            if p.poll() is None:p.kill();p.wait(4)
        self.jobs.clear()
    def logs(self):
        out={}
        for k in VOTERS:
            f=self.root/f"log-{k}.txt"
            if f.exists():
                # No fixture keys or auth data should enter evidence.
                out[str(k)]=f.read_text()[-1800:].replace(str(self.root),"<fixture>").replace(PRIVATE,"<fixture-password>")
        return out
    def view(self,k):
        return json.loads((self.replica(k)/"raft.json").read_text())
    def disk(self,k):
        return json.loads((self.replica(k)/"applied.json").read_text())
    def engine(self,k):
        return json.loads(bytes(self.disk(k)["live"]["js_image"]))
    def leader(self,eligible=VOTERS,newer=0):
        def find():
            accepts=[]
            for i in eligible:
                v=self.view(i)["vote"]
                if not v or not v.get("committed"):return None
                l=v["leader_id"]
                if l["term"]<=newer or l["voted_for"] not in eligible:return None
                accepts.append((l["term"],l["voted_for"]))
            return accepts[0] if all(x==accepts[0] for x in accepts) else None
        return wait(find,"live voters agree on persisted committed Raft vote")
    @asynccontextmanager
    async def link(self,k,user="fixture",password=PRIVATE):
        async def quiet(_):pass
        nc=await nats.connect(f"nats://127.0.0.1:{self.nats[k]}",user=user,password=password,
                              allow_reconnect=False,max_reconnect_attempts=0,connect_timeout=.5,error_cb=quiet)
        try:yield nc
        finally:await nc.close()

def acked(puback,seq,duplicate=False):
    same((puback.stream,puback.seq,bool(puback.duplicate)),("CASE",seq,duplicate),"full broker PubAck")

async def state(js,delivered,floor,pending,available):
    x=await js.consumer_info("CASE","D")
    same((x.delivered.stream_seq,x.delivered.consumer_seq,x.ack_floor.stream_seq,x.ack_floor.consumer_seq,
          x.num_ack_pending,x.num_pending),(delivered,delivered,floor,floor,pending,available),"durable state")

async def no_receive(sub):
    try: result=await sub.next_msg(timeout=.16)
    except ClientTimeout:return
    raise AssertionError(f"other connection received a response not bound to it ({len(result.data)} bytes)")

async def serving(nc):
    # The persisted vote can be visible before the new leader commits/applies
    # its blank entry and is ready to answer locally or through the follower.
    # Poll a non-mutating public API only; never retry a publish or ACK here.
    until=time.monotonic()+6
    while True:
        try:
            response=await nc.request("$JS.API.INFO",b"",timeout=.5)
            reply=json.loads(response.data)
            need("error" not in reply and reply.get("type","").endswith("account_info_response"), "public account readiness")
            return
        except (NoRespondersError,ClientTimeout):
            if time.monotonic()>=until:raise
            await asyncio.sleep(.04)


async def begin(nc):
    context=nc.jetstream(timeout=2.5)
    stream=await context.add_stream(name="CASE",subjects=["events.*"],storage=api.StorageType.FILE,num_replicas=3)
    same(stream.config.num_replicas,3)
    await context.add_consumer("CASE",config=api.ConsumerConfig(durable_name="D",
                              ack_policy=api.AckPolicy.EXPLICIT,ack_wait=120,num_replicas=3))
    return context


async def pull(nc,seq,body):
    sub=await nc.jetstream().pull_subscribe("events.x",durable="D",stream="CASE")
    item,=await sub.fetch(1,timeout=2.5)
    same((item.subject,item.metadata.sequence.stream,item.data),("events.x",seq,body))
    return item

async def denied(c,k):
    errors_seen=[]
    async def err(e):errors_seen.append(str(e))
    try:
        nc=await nats.connect(f"nats://127.0.0.1:{c.nats[k]}",user="fixture",password="wrong-fixture-password",
                             allow_reconnect=False,max_reconnect_attempts=0,connect_timeout=.4,error_cb=err)
    except (ClientError,NoServersError) as error:
        need("Authorization" in " ".join([str(error),*errors_seen]),"negative control must be an auth rejection")
    else:
        await nc.close()
        raise AssertionError("wrong credential authenticated")

async def full(c):
    for i in VOTERS:c.start(i)
    term,leader=c.leader()
    follower=next(i for i in VOTERS if i!=leader)
    await denied(c,follower)
    async with c.link(follower,"outside") as outside,c.link(follower,"watcher") as watcher,c.link(follower) as publisher:
        try:
            await outside.request("$JS.API.INFO",b"",timeout=.5)
        except (NoRespondersError,ClientTimeout):
            pass
        else: raise AssertionError("unselected account can request selected-account JetStream")
        same_account=await watcher.subscribe("_INBOX.>")
        other_account=await outside.subscribe("_INBOX.>")
        await watcher.flush(timeout=1);await outside.flush(timeout=1)
        await serving(publisher)
        js=await begin(publisher)
        pause=c.replica(follower)/"hold-apply"
        pause.touch()
        task=asyncio.create_task(js.publish("events.x",DATA1,headers=META1))
        try:
            reach=c.replica(follower)/"waiting-apply"
            await asyncio.to_thread(wait,lambda:reach.read_text()=="events.x","real follower Engine received committed command")
            await asyncio.sleep(.12)
            need(not task.done(),"response released before the requesting follower persisted actual Engine apply")
            pause.unlink()
            acked(await asyncio.wait_for(task,2),1)
        finally:
            if not task.done(): task.cancel();await asyncio.gather(task,return_exceptions=True)
        await no_receive(same_account);await no_receive(other_account)
        acked(await js.publish("events.x",DATA2),2)
        acked(await js.publish("events.x",DATA3),3)
        first=await pull(publisher,1,DATA1)
        _second=await pull(publisher,2,DATA2)
        await first.ack_sync(timeout=2.5)
        c.kill(leader)
    eligible=[n for n in VOTERS if n!=leader]
    term2,after=c.leader(eligible,newer=term)
    async with c.link(after) as active:
        await serving(active)
        js=active.jetstream(timeout=2.5)
        await state(js,2,1,1,1)
        acked(await js.publish("events.x",b"duplicate not replacing binary body",headers=META1),1,duplicate=True)
        msg=await js.get_msg("CASE",seq=1)
        same(msg.data,DATA1)
        same(msg.headers["Ordinal"],"1")
        next_msg=await pull(active,3,DATA3)
        await next_msg.ack_sync(timeout=2)
        await state(js,3,1,1,0)
        for i in range(4,20):acked(await js.publish("events.x",f"post-election-{i}".encode()),i)
    def purge():
        p=c.view(after).get("purged")
        return p["index"] if p and p["index"]>=19 else None
    through=wait(purge,"actual full backend compacted covers test writes")
    c.start(leader)
    install=wait(lambda:c.disk(leader)["installs"] or None,"old full broker installed an OpenRaft snapshot")
    full_image=c.engine(after)
    wait(lambda:c.engine(leader)==full_image,"compacted application image converged")
    need(all(k in full_image["streams"] for k in ("CASE",)),"snapshot lost JetStream stream")
    for k in VOTERS:c.kill(k)
    for k in VOTERS:c.start(k)
    _,cold=c.leader()
    async with c.link(cold) as active:
        await serving(active)
        js=active.jetstream(timeout=2.5)
        await state(js,3,1,1,16)
        acked(await js.publish("events.x",b"same stable ID after all processes restart",headers=META1),1,True)
        same((await js.get_msg("CASE",seq=1)).data,DATA1)
        remaining=[n for n in VOTERS if n!=cold]
        for k in remaining:c.kill(k)
        try:
            confirmed=await js.publish("events.x",b"no full broker majority",timeout=3)
        except (NoRespondersError,ClientTimeout,errors.NoStreamResponseError,errors.ServiceUnavailableError):
            await active.flush(timeout=2)
        else:raise AssertionError(f"minority got a positive JetStream PubAck: {confirmed!r}")
    for k in remaining:c.start(k)
    _,healed=c.leader()
    async with c.link(healed) as active:
        await serving(active)
        js=active.jetstream(timeout=2.5)
        need((await js.stream_info("CASE")).state.last_seq>=19,"original data survives loss of quorum")
        marker=await js.publish("events.x",b"majority restored")
        need(marker.seq in (20,21),"unexpected sequence after the ambiguous write")
    return {"real_broker_auth_denied_wrong_credential":True,"separate_account_has_no_js_service":True,
            "same_and_other_account_cannot_see_reply":True,
            "follower_holds_reply_until_own_engine_fsync":True,"real_ack_floor_after_sigkill":1,
            "original_payload_retained_with_duplicate_msg_id":True,"pending_ack_gap":True,
            "log_purged_through":through,"actual_rejoin_snapshot_installs":install,"three_cold_stores_opened":True,
            "isolated_remaining_node_no_positive_puback":True,"majority_recovered":True}

async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary",type=Path);p.add_argument("keygen",type=Path)
    p.add_argument("--report",type=Path,required=True);p.add_argument("--repeat",type=int,default=1)
    a=p.parse_args()
    if a.repeat<1 or a.report.exists() or a.report.is_symlink():p.error("positive repeat and new report required")
    binary,keygen=a.binary.resolve(strict=True),a.keygen.resolve(strict=True)
    frozen,digest_key=digest(binary),digest(keygen)
    outputs=[]
    for i in range(a.repeat):
        with tempfile.TemporaryDirectory(prefix="full-broker-openraft-") as d:
            test=Full(Path(d),binary,keygen)
            started=time.monotonic()
            try:
                row=await full(test);row["elapsed_ms"]=round(1000*(time.monotonic()-started))
            except Exception as e:
                import traceback
                traceback.print_exc()
                row={"error":type(e).__name__+": "+str(e),"logs":test.logs()}
            finally:test.close()
            outputs.append(row);print("FAIL" if "error" in row else "PASS",i+1,row,flush=True)
    same(digest(binary),frozen);same(digest(keygen),digest_key)
    with a.report.open("x") as f:
        json.dump({"binary_sha256":frozen,"keygen_sha256":digest_key,"openraft_git":OPEN,
                   "official_client":importlib.metadata.version("nats-py"),"harness_sha256":digest(Path(__file__)),
                   "cases":outputs},f,indent=2);f.write("\n")
    return int(any("error" in r for r in outputs))
if __name__=="__main__":
    raise SystemExit(asyncio.run(main()))
