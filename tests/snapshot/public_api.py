#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Own-server public JetStream backup tests using the official nats-py client."""
from __future__ import annotations
import argparse
import asyncio
import contextlib
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import tempfile

import nats

API="$JS.API.STREAM."
PREFIX="io.nats.jetstream.api.v1."


def require(c, why):
    if not c:
        raise AssertionError(why)


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return s.getsockname()[1]


def encode(v):
    return json.dumps(v,separators=(",",":")).encode()


class Server:
    def __init__(self, binary, root):
        self.binary,self.root=binary,root
        self.store=root/"data"
        self.log=root/"server.log"
        self.process=None
        self.port=None

    def start(self):
        self.root.mkdir(exist_ok=True)
        self.port=port()
        with self.log.open("ab") as log:
            self.process=subprocess.Popen([self.binary,"-a","127.0.0.1","-p",str(self.port),
                "-js","-sd",str(self.store)],cwd=self.root,stdin=subprocess.DEVNULL,stdout=log,stderr=log)

    def stop(self, hard=False):
        if self.process and self.process.poll() is None:
            (self.process.kill if hard else self.process.terminate)()
            returned=self.process.wait(timeout=5)
            require(returned in (0,-9,-15),f"test child exited {returned}")
        self.process=None

    @contextlib.asynccontextmanager
    async def connection(self):
        async def no_error(_): pass
        last=None
        for _ in range(60):
            require(self.process.poll() is None,self.log.read_text())
            try:
                c=await nats.connect(f"nats://127.0.0.1:{self.port}",connect_timeout=0.15,
                    max_reconnect_attempts=0,allow_reconnect=False,error_cb=no_error)
                break
            except (OSError,nats.errors.Error) as e:
                last=repr(e)
                await asyncio.sleep(0.04)
        else:
            raise TimeoutError(last)
        try:
            yield c
        finally:
            await c.close()

    def image_sha(self):
        files=list(self.store.glob("jetstream-rust/*/rust-jetstream-v1/state.json"))
        return hashlib.sha256(files[0].read_bytes()).hexdigest() if files else None


async def request(c,subject,payload,kind):
    inp=payload if isinstance(payload,bytes) else encode(payload)
    reply=await c.request(subject,inp,timeout=3)
    data=json.loads(reply.data)
    require(data.get("type")==PREFIX+kind+"_response",(subject,data))
    return data


async def subscription_barrier(c):
    # In nats-py 2.17.0 PING can go out before a queued SUB. Use a real
    # self-delivery over this connection before the manager negotiates a
    # snapshot. No sleep, operation retry, or increased timeout is needed.
    topic=c.new_inbox()
    sentinel=await c.subscribe(topic)
    try:
        await c.publish(topic,b"ready")
        got=await sentinel.next_msg(timeout=2)
        require(got.data==b"ready","subscription-ready barrier")
    finally:
        await sentinel.unsubscribe()


async def snapshot(c,stream,*,exclude=False,archive_format=None,spy=None,receiver=None):
    receiver=receiver or c
    target=c.new_inbox()
    subscription=await receiver.subscribe(target)
    shadow=await spy.subscribe(target) if spy else None
    await subscription_barrier(receiver)
    if spy: await subscription_barrier(spy)
    req={"deliver_subject":target,"chunk_size":1024,"window_size":1024,"no_consumers":exclude}
    if archive_format: req["archive_format"]=archive_format
    meta=await request(c,API+"SNAPSHOT."+stream,req,"stream_snapshot")
    require("error" not in meta,meta)
    chunks=[]
    while True:
        m=await subscription.next_msg(timeout=4)
        if not m.data:
            require(not m.headers or m.headers.get("Status") in ("204",None),m.headers)
            break
        require(len(m.data)<=1024,"advertised chunk limit not respected")
        chunks.append(m.data)
        if m.reply:
            require(m.reply.startswith("$JS.SNAPSHOT.ACK."),m.reply)
            await receiver.publish(m.reply,b"")
    await subscription.unsubscribe()
    if shadow:
        try:
            got=await shadow.next_msg(timeout=0.12)
        except nats.errors.TimeoutError:
            pass
        else:
            raise AssertionError(f"non-owner observed snapshot data {len(got.data)}")
        await shadow.unsubscribe()
    require(len(chunks)>1,"test fixture needs multiple chunks")
    return meta,b"".join(chunks),len(chunks)


async def begin(c,meta,expected_error=None):
    name=meta["config"]["name"]
    data=await request(c,API+"RESTORE."+name,{"config":meta["config"],"state":meta["state"]},"stream_restore")
    if expected_error is not None:
        require(data.get("error",{}).get("err_code")==expected_error,data)
        return data
    require("error" not in data,data)
    inbox=data["deliver_subject"]
    require(inbox.startswith("$JS.SNAPSHOT.RESTORE."+name+"."),inbox)
    return inbox


async def upload(c,inbox,image,step=2048):
    for i in range(0,len(image),step):
        m=await c.request(inbox,image[i:i+step],timeout=3)
        if m.data: # explicit premature failure, never treat it as acceptance
            return json.loads(m.data)
    return await request(c,inbox,b"","stream_create")


async def seed(c,*,with_consumer,trailing_gap=False):
    js=c.jetstream()
    await js.add_stream(name="BACKUP",subjects=["events.*"],storage="file",
                        max_msgs=400,duplicate_window=60)
    for i in range(1,17):
        body=bytes([i,0,255,13,10])*850
        result=await js.publish("events.a",body,headers={"Nats-Msg-Id":f"snapshot-{i}","Marker":str(i)})
        require(result.seq==i,"incorrect sequence")
    require(await js.delete_msg("BACKUP",3),"did not delete fixture gap")
    if trailing_gap:
        require(await js.delete_msg("BACKUP",16),"did not delete trailing fixture gap")
    if with_consumer:
        from nats.js.api import ConsumerConfig
        await js.add_consumer("BACKUP", ConsumerConfig(durable_name="BACKUP_D",ack_wait=120,ack_policy="explicit"))
        sub=await js.pull_subscribe("events.*",stream="BACKUP",durable="BACKUP_D")
        first,second=await sub.fetch(2,timeout=2)
        require(first.metadata.sequence.stream==1 and second.metadata.sequence.stream==2,"bad initial cursor")
        await first.ack_sync(timeout=2)
        ci=await js.consumer_info("BACKUP","BACKUP_D")
        require((ci.ack_floor.stream_seq,ci.num_ack_pending)==(1,1),ci)


async def inaccessible(c,inbox,payload):
    try:
        await c.request(inbox,payload,timeout=0.25)
    except (nats.errors.TimeoutError,nats.errors.NoRespondersError):
        return
    raise AssertionError("non-owner unexpectedly got restore ACK")


async def reauthenticate_abandons_upload(server,meta,first_chunk):
    """A new accepted CONNECT cannot continue staging from the previous login."""
    reader,writer=await asyncio.open_connection("127.0.0.1",server.port)
    await asyncio.wait_for(reader.readline(),2)
    connect=b'CONNECT {"verbose":false,"pedantic":false,"headers":true,"no_responders":true}\r\n'
    reply="_INBOX.snapshot.reauth"
    async def install_inbox():
        writer.write(connect+f"SUB {reply} inbox\r\nPING\r\n".encode())
        await writer.drain()
        line=await asyncio.wait_for(reader.readline(),2)
        require(line==b"PONG\r\n",line)
    async def exchange(subject,body):
        writer.write(f"PUB {subject} {reply} {len(body)}\r\n".encode()+body+b"\r\n")
        await writer.drain()
        line=await asyncio.wait_for(reader.readline(),2)
        fields=line.split()
        require(fields[:3] in ([b"MSG",reply.encode(),b"inbox"],
                              [b"HMSG",reply.encode(),b"inbox"]),line)
        data=await asyncio.wait_for(reader.readexactly(int(fields[-1])+2),2)
        return fields[0],data[:-2]
    try:
        await install_inbox()
        kind,body=await exchange(API+"RESTORE.BACKUP",encode({"config":meta["config"],"state":meta["state"]}))
        require(kind==b"MSG",body)
        receiver=json.loads(body)["deliver_subject"]
        require(await exchange(receiver,first_chunk)==(b"MSG",b""),"first chunk not staged")
        await install_inbox()
        kind,body=await exchange(receiver,first_chunk)
        require(kind==b"HMSG" and body.startswith(b"NATS/1.0 503"),
                "old session still accepted bytes after authentication renewed")
    finally:
        writer.close()
        await writer.wait_closed()


async def record_time(c, seq):
    r=await request(c,API+"MSG.GET.BACKUP",{"seq":seq},"stream_msg_get")
    return r["message"]["time"]


async def read_back(c,has_consumer,*,dedup=True,trailing_gap=False,time_from=None):
    js=c.jetstream()
    info=await js.stream_info("BACKUP")
    require((info.state.messages,info.state.first_seq,info.state.last_seq)==
            (14 if trailing_gap else 15,1,16),info)
    m=await js.get_msg("BACKUP",seq=4)
    require(m.data==bytes([4,0,255,13,10])*850 and m.headers["Marker"]=="4","payload/headers drift")
    if time_from is not None:
        require(await record_time(c,4)==time_from,"nanosecond timestamp drift")
    if trailing_gap:
        try:
            await js.get_msg("BACKUP",seq=16)
        except nats.js.errors.NotFoundError:
            pass
        else:
            raise AssertionError("trailing deleted message resurrected")
    if has_consumer:
        ci=await js.consumer_info("BACKUP","BACKUP_D")
        require((ci.ack_floor.stream_seq,ci.num_ack_pending)==(1,1),ci)
        sub=await js.pull_subscribe("events.*",stream="BACKUP",durable="BACKUP_D")
        nxt,=await sub.fetch(1,timeout=2)
        require(nxt.metadata.sequence.stream==4,"restored cursor did not skip removed seq")
        await nxt.ack_sync(timeout=2)
    if dedup:
        duplicate=await js.publish("events.a",b"not stored",headers={"Nats-Msg-Id":"snapshot-1"})
        require(duplicate.duplicate and duplicate.seq==1,"dedup not recovered")
    require((await js.publish("events.a",b"after restore")).seq==17,"last assigned sequence drift")


async def native(root,binary):
    a=Server(binary,root/"source")
    b=Server(binary,root/"dest")
    c=Server(binary,root/"invalid")
    try:
        a.start(); b.start(); c.start()
        async with a.connection() as origin,a.connection() as unrelated:
            await seed(origin,with_consumer=True)
            meta,image,chunks=await snapshot(origin,"BACKUP",spy=unrelated,archive_format="native-v1")
            require(image.startswith(b"NRJSNP01"),"expected native archive")
            _,delegated,d_chunks=await snapshot(origin,"BACKUP",receiver=unrelated,archive_format="native-v1")
            require(delegated==image and d_chunks==chunks,"unique pre-subscribed peer got divergent image")
            ambiguous=origin.new_inbox()
            async with a.connection() as also:
                x=await unrelated.subscribe(ambiguous)
                y=await also.subscribe(ambiguous)
                await subscription_barrier(unrelated); await subscription_barrier(also)
                reject=await request(origin,API+"SNAPSHOT.BACKUP",{"deliver_subject":ambiguous},"stream_snapshot")
                require(reject["error"]["err_code"]==10015,reject)
                await x.unsubscribe(); await y.unsubscribe()
            for ordinary in ("$JS.SNAPSHOT.app","$JS.SNAPSHOT.ACK.UNKNOWN","$JS.SNAPSHOT.RESTORE.UNKNOWN"):
                s=await unrelated.subscribe(ordinary)
                await subscription_barrier(unrelated)
                await origin.publish(ordinary,b"ordinary Core NATS data")
                got=await s.next_msg(timeout=2)
                require(got.data==b"ordinary Core NATS data","control-like Core publication lost")
                await s.unsubscribe()
            unsafe=await request(origin,API+"SNAPSHOT.BACKUP",{"deliver_subject":"$JS.API.STREAM.DELETE.BACKUP"},
                                 "stream_snapshot")
            require(unsafe["error"]["err_code"]==10015,unsafe)
            await begin(origin,meta,10130)
        async with c.connection() as malformed:
            js=malformed.jetstream()
            before=c.image_sha()
            truncated=await upload(malformed,await begin(malformed,meta),image[:-7])
            require(truncated.get("error",{}).get("err_code")==10062,truncated)
            require(c.image_sha()==before,"truncated upload committed changes")
            mutable=bytearray(image);mutable[-1]^=0x04
            broken=await upload(malformed,await begin(malformed,meta),bytes(mutable))
            require(broken.get("error",{}).get("err_code")==10062,broken)
            require(c.image_sha()==before,"malformed upload committed changes")
            with contextlib.suppress(nats.js.errors.NotFoundError):
                await js.stream_info("BACKUP")
                raise AssertionError("partially restored stream visible")
            # Closing a partial upload revokes its unique temporary subject.
            abandoned=await begin(malformed,meta)
            require(not (await malformed.request(abandoned,image[:3096],timeout=2)).data,"no chunk ACK")
        async with c.connection() as again:
            await inaccessible(again,abandoned,image[:40])
            valid=await upload(again,await begin(again,meta),image)
            require("error" not in valid,valid)
        async with b.connection() as ready:
            await ready.flush()
        await reauthenticate_abandons_upload(b,meta,image[:3096])
        async with b.connection() as dest,b.connection() as other:
            inbox=await begin(dest,meta)
            await inaccessible(other,inbox,image[:500])
            restored=await upload(dest,inbox,image)
            require("error" not in restored,restored)
            await begin(dest,meta,10130)
        # No grace period after terminal response.
        b.stop(hard=True);b.start()
        async with b.connection() as recovered:
            await read_back(recovered,True)
        return dict(native_native=True,chunk_count=chunks,safer_owner_scope=True,
                    single_delegated_exact_receiver=True,ambiguous_delegate_rejected=True,
                    accepted_reconnect_revokes_active_upload=True,
                    unrelated_snapshot_prefix_preserves_core_delivery=True,
                    truncated_or_bad_hash_fails_closed=True,existing_no_overwrite=True,
                    preserves_durable_floor_pending_gap_headers_data_sequence=True,
                    sigkill_after_terminal_answer=True)
    finally:
        for proc in (a,b,c): proc.stop()


async def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary",type=Path)
    p.add_argument("--report",type=Path)
    p.add_argument("--repeat",type=int,default=1)
    a=p.parse_args()
    require(a.repeat>=1,"positive --repeat required")
    binary=a.binary.resolve(strict=True)
    dig=hashlib.sha256(binary.read_bytes()).hexdigest()
    results=[]
    for _ in range(a.repeat):
        with tempfile.TemporaryDirectory(prefix="nats-snap-api-") as d:
            results.append(await native(Path(d),binary))
            print("PASS real NATS TCP native snapshot/restore, durable state, failed commit and restart",flush=True)
    require(dig==hashlib.sha256(binary.read_bytes()).hexdigest(),"tested binary changed")
    if a.report:
        with a.report.open("x") as f:
            json.dump({"sha256":dig,"client":"nats-py 2.17.0","runs":results},f,indent=2)
            f.write("\n")


if __name__=="__main__":
    asyncio.run(main())
