#!/usr/bin/env python3
"""Full-broker local response lifetime, pipeline ordering and store admission."""
from __future__ import annotations
import argparse
import asyncio

import importlib.metadata
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from nats.errors import NoRespondersError
from nats.js import errors

from test_full import Full, PRIVATE, VOTERS, acked, begin, digest, need, same, serving, wait


def connect(user, name):
    return b"CONNECT "+json.dumps({"user":user,"pass":PRIVATE,"name":name,
        "verbose":False,"protocol":1,"headers":True,"no_responders":True}).encode()+b"\r\n"


async def line(reader, timeout=2):
    msg=await asyncio.wait_for(reader.readline(),timeout)
    need(bool(msg), "TCP connection remains alive")
    return msg


async def pong(reader, writer):
    writer.write(b"PING\r\n")
    await writer.drain()
    # Protocol 1 CONNECT can deliver one authenticated INFO update (the
    # original broker advertises connect_info); no MSG/ERR is swallowed.
    message=await line(reader)
    if message.startswith(b"INFO "):
        info=json.loads(message[5:])
        same(info.get("remote_account"),"JET","broker reports chosen authenticated account")
        message=await line(reader)
    same(message,b"PONG\r\n","real TCP session barrier")


def pub(body, inbox, msgid):
    h=b"NATS/1.0\r\nNats-Msg-Id: "+msgid+b"\r\n\r\n"
    return f"HPUB events.x {inbox} {len(h)} {len(h)+len(body)}\r\n".encode()+h+body+b"\r\n"


async def got_seq(reader, inbox, sid, seq):
    header=(await line(reader)).split()
    same(header[:3],[b"MSG",inbox.encode(),str(sid).encode()],"bound raw PubAck message")
    size=int(header[-1])
    answer=await asyncio.wait_for(reader.readexactly(size+2),2)
    same(answer[-2:],b"\r\n")
    same(json.loads(answer[:-2]),{"stream":"CASE","seq":seq},"pipeline sequence")


async def proof(c, follower, count):
    await asyncio.to_thread(wait,lambda:c.engine(follower)["streams"]["CASE"]["seq"]==count,
                            f"follower actual durable sequence is {count}")


async def exercise(c):
    for k in VOTERS:c.start(k)
    _,leader=c.leader()
    follower=next(k for k in VOTERS if k!=leader)
    flag=c.replica(follower)/"hold-apply"
    entered=c.replica(follower)/"waiting-apply"

    try:
        async with c.link(follower) as nc:
            await serving(nc)
            js=await begin(nc)
            flag.touch()
            start=time.monotonic()
            task=asyncio.create_task(js.publish("events.x",b"unobserved-confirmation",headers={"Nats-Msg-Id":"boundary-1"}))
            try:
                await asyncio.to_thread(wait,lambda:entered.read_text()=="events.x","owned follower reached apply")
                try:
                    await asyncio.wait_for(asyncio.shield(task),1.6)
                except (NoRespondersError,errors.NoStreamResponseError,errors.ServiceUnavailableError):
                    elapsed_ms=round((time.monotonic()-start)*1000)
                    need(450<elapsed_ms<1600,"actual follower returned bounded unconfirmed, not client-side deadline")
                    need(flag.exists() and entered.exists(),"follower apply still held at negative reply boundary")
                else:raise AssertionError("follower positively confirmed before applying its local state")
            finally:
                flag.unlink(missing_ok=True)
                if not task.done():task.cancel();await asyncio.gather(task,return_exceptions=True)
            await proof(c,follower,1)
            acked(await js.publish("events.x",b"changed retry",headers={"Nats-Msg-Id":"boundary-1"}),1,True)
            same((await js.get_msg("CASE",seq=1)).data,b"unobserved-confirmation")

            reader,writer=await asyncio.open_connection("127.0.0.1",c.nats[follower])
            try:
                need((await line(reader)).startswith(b"INFO "),"actual original broker codec")
                writer.write(connect("fixture","old-session")+b"SUB _INBOX.owned 1\r\n")
                await pong(reader,writer)
                flag.touch()
                writer.write(pub(b"pending before reauth","_INBOX.owned",b"boundary-2"))
                await writer.drain()
                await asyncio.to_thread(wait,lambda:entered.read_text()=="events.x","old request has committed before reauth")
                writer.write(connect("watcher","new-session")+b"SUB _INBOX.owned 2\r\n")
                await pong(reader,writer)
                flag.unlink()
                await proof(c,follower,2)
                try:
                    unexpected=await line(reader,.31)
                except asyncio.TimeoutError:pass
                else:raise AssertionError(f"stale reply reached reauthenticated socket: {unexpected[:60]!r}")
                writer.write(b"SUB _INBOX.pipeline.first 3\r\nSUB _INBOX.pipeline.second 4\r\n")
                await pong(reader,writer)
                writer.write(pub(b"pipeline first","_INBOX.pipeline.first",b"boundary-3")+
                             pub(b"pipeline second","_INBOX.pipeline.second",b"boundary-4"))
                await writer.drain()
                await got_seq(reader,"_INBOX.pipeline.first",3,3)
                await got_seq(reader,"_INBOX.pipeline.second",4,4)
                await proof(c,follower,4)
                same((await js.get_msg("CASE",seq=3)).data,b"pipeline first")
                same((await js.get_msg("CASE",seq=4)).data,b"pipeline second")
            finally:
                writer.close()
                await writer.wait_closed()
        async with c.link(follower,"outside") as nc:
            sub=await nc.subscribe("core.local")
            await nc.flush(timeout=1)
            await nc.publish("core.local",b"core outside selected js account")
            same((await sub.next_msg(timeout=1)).data,b"core outside selected js account")
    finally:
        flag.unlink(missing_ok=True)

    for k in VOTERS:c.kill(k)
    cfg=c.root/f"node-{follower}.conf"
    lab=c.root/f"node-{follower}.json"
    k=json.loads(lab.read_text());k["fresh"]=False;lab.write_text(json.dumps(k))
    env=dict(os.environ);env.pop("NATS_RUST_EXPERIMENTAL_RAFT_CONFIG",None)
    standalone=subprocess.run([c.binary,"-c",cfg],env=env,cwd=c.root,stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT,text=True,timeout=3)
    need(standalone.returncode!=0 and "standalone fallback refused" in standalone.stdout,
         f"default-mode open rejection: {standalone.stdout!r}")
    for name in ("applied.json","raft.json"):
        old=c.replica(follower)/name
        shadow=old.with_name(name+".fixture-owned")
        original=digest(old)
        old.rename(shadow)
        try:
            out=subprocess.run([c.binary,"-c",cfg],env=dict(env,NATS_RUST_EXPERIMENTAL_RAFT_CONFIG=str(lab)),
                               cwd=c.root,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=3)
            hint=f"existing OpenRaft voter is missing its required {name} checkpoint"
            need(out.returncode!=0 and hint in out.stdout,f"existing mode not reset: {out.stdout!r}")
            need(not old.exists(),"rejected startup wrote a new empty state in place of missing store")
            same(digest(shadow),original,"rejected startup must not modify preserved state")
        finally:shadow.rename(old)
    return {"local_proof_unconfirmed_with_apply_still_held_ms":elapsed_ms,
            "stable_id_retry_retains_original":True,"accepted_reconnect_cancels_previous_reply":True,
            "new_authenticated_socket_session_has_ordered_pubacks":True,
            "other_account_core_works":True,"standalone_open_refused_without_reset":True,
            "missing_log_and_applied_file_refused_without_empty_fallback":True}


async def main():
    a=argparse.ArgumentParser(description=__doc__)
    a.add_argument("binary",type=Path);a.add_argument("keygen",type=Path)
    a.add_argument("--report",type=Path,required=True);a.add_argument("--repeat",type=int,default=1)
    args=a.parse_args()
    if args.report.exists() or args.report.is_symlink() or args.repeat<=0:a.error("fresh report and repeat required")
    binary,keygen=args.binary.resolve(strict=True),args.keygen.resolve(strict=True)
    checked=digest(binary);rows=[]
    for i in range(args.repeat):
        with tempfile.TemporaryDirectory(prefix="openraft-real-lifetime-") as d:
            c=Full(Path(d),binary,keygen)
            try:row=await exercise(c)
            except Exception as e:
                import traceback
                traceback.print_exc()
                row={"error":type(e).__name__+": "+str(e),"logs":c.logs()}
            finally:c.close()
            rows.append(row)
            print("FAIL" if "error" in row else "PASS",i+1,row,flush=True)
    same(digest(binary),checked)
    with args.report.open("x") as f:
        json.dump({"binary_sha256":checked,"keygen_sha256":digest(keygen),
                   "official_client":importlib.metadata.version("nats-py"),"harness_sha256":digest(Path(__file__)),
                   "cases":rows},f,indent=2);f.write("\n")
    return int(any("error" in row for row in rows))

if __name__=="__main__":raise SystemExit(asyncio.run(main()))
