#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Public Go/Rust archive preserves Original Replay's durable cursor, not its timer."""
from __future__ import annotations

import argparse
import asyncio
from importlib.metadata import version
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from nats.js.api import ConsumerConfig, ReplayPolicy
from public_api import Server, begin, require, snapshot, upload
import public_api
from recovered_pause import GO, sha
from replay_original import S, C, TOPIC, ack, pace, pull
import replay_original

MAGIC = b"\xff\x06\x00\x00S2sTwO"


def body(seq):
    return hashlib.shake_128(b"synthetic-replay-" + bytes([seq])).digest(1400)


async def event(c, seq):
    pub = await c.jetstream().publish(TOPIC, body(seq), headers={"Index":str(seq)})
    require(pub.seq == seq, f"incorrect fixture sequence {pub.seq}")


async def receive(inbox, seqs):
    rows = []
    for seq in seqs:
        m = await inbox.next_msg(timeout=2.5)
        t = time.monotonic()
        require(m.subject == TOPIC and m.data == body(seq) and m.headers["Index"] == str(seq)
                and m.metadata.sequence.stream == seq and m.metadata.num_delivered == 1,
                f"cursor/order/payload at {seq}")
        rows.append((m,t))
    return rows


async def observed(c, *, delivered, floor, pending, unread):
    state = await c.jetstream().consumer_info(S, C)
    require((state.config.replay_policy, state.config.ack_wait, state.delivered.stream_seq,
             state.delivered.consumer_seq, state.ack_floor.stream_seq, state.ack_floor.consumer_seq,
             state.num_ack_pending, state.num_pending, state.num_waiting)
            == (ReplayPolicy.ORIGINAL, 90., delivered, delivered, floor, floor, pending, unread, 0),
            "archive cursor, config, outstanding ACK or live pull changed: "
            f"{state.delivered.stream_seq}/{state.ack_floor.stream_seq}/{state.num_ack_pending}/{state.num_pending}")
    return state


async def transfer(src, dst, root, *, native=False, explicit=False, restart=True):
    source, target = Server(src, root/"source"), Server(dst, root/"dest")
    source.start()
    try:
        async with source.connection() as c:
            await c.jetstream().add_stream(name=S, subjects=[TOPIC], storage="file")
            await event(c,1)
            await asyncio.sleep(.32)
            await event(c,2)
            await asyncio.sleep(.36)
            await event(c,3)
            await c.jetstream().add_consumer(S, ConsumerConfig(durable_name=C, ack_policy="explicit",
                                                               ack_wait=90, replay_policy=ReplayPolicy.ORIGINAL))
            at,i = await pull(c,batch=2)
            first = await receive(i,(1,2))
            pace(first,start=at)
            await ack(first[:1])
            # This record was not in the source consumer's startup history.
            # At restore it must belong to the archived backlog, not live tail.
            await asyncio.sleep(.34)
            await event(c,4)
            await observed(c,delivered=2,floor=1,pending=1,unread=2)
            format = "native-v1" if native else "go-v2.15.4" if explicit else None
            meta,image,chunks = await snapshot(c,S,archive_format=format)
            require(image.startswith(b"NRJSNP01" if native else MAGIC), "unexpected archive format")
        target.start()
        async with target.connection() as c:
            done = await upload(c,await begin(c,meta),image)
            require("error" not in done, done.get("error"))
        if restart:
            target.stop(hard=True)
            target.start()
        async with target.connection() as c:
            await observed(c,delivered=2,floor=1,pending=1,unread=2)
            start,i = await pull(c,batch=2)
            archived = await receive(i,(3,4))
            restored = pace(archived,start=start)
            await ack(archived)
            await observed(c,delivered=4,floor=1,pending=1,unread=0)
            _,empty = await pull(c,no_wait=True,age=0)
            e = await empty.next_msg(timeout=2.5)
            require((e.headers or {}).get("Status") == "404", "confirmed empty historical boundary")
            await event(c,5)
            await asyncio.sleep(.33)
            await event(c,6)
            start,i = await pull(c,batch=2)
            current = await receive(i,(5,6))
            live = pace(current,start=start,immediate=True)
            await ack(current)
            await observed(c,delivered=6,floor=1,pending=1,unread=0)
        return {
            "archive":"native-v1" if native else "go-framed",
            "terminal_restore_ack":True, "sigkill_after_ack":restart, "chunks":chunks,
            "delivered_before_restore":2, "retained_ack_floor":1, "retained_ack_pending":1,
            "restored_first_unread":[3,4], "source_live_record_became_archived_history":True,
            "no_wait_before_tail":404, "immediate_live":[5,6],
            "timing":{"restored":restored,"live":live},
        }
    finally:
        source.stop()
        target.stop()


async def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go",type=Path,required=True)
    parser.add_argument("--rust",type=Path)
    parser.add_argument("--repeat",type=int,default=1)
    parser.add_argument("--report",type=Path,required=True)
    parser.add_argument("--without-restart",action="store_true",help="test the running restore boundary")
    a=parser.parse_args()
    go=a.go.resolve(strict=True)
    rust=a.rust.resolve(strict=True) if a.rust else None
    require(sha(go)==GO and (rust is None or sha(rust)!=GO) and a.repeat>0
            and not a.report.exists() and version("nats-py")=="2.17.0","pinned inputs/fresh report")
    report={"go_sha256":GO,"rust_sha256":sha(rust) if rust else None,
            "tools":{"fixture_sha256":sha(__file__),"helper_sha256":sha(public_api.__file__),
                     "replay_sha256":sha(replay_original.__file__),"nats_py":version("nats-py")},"rows":[]}
    modes={"GG":(go,go,{})}
    if rust:
        modes.update({"GR":(go,rust,{}),"RG":(rust,go,{"explicit":True}),
                      "RR":(rust,rust,{}),"RR-native":(rust,rust,{"native":True})})
    for turn in range(1,a.repeat+1):
        for label,(left,right,opts) in modes.items():
            row={"round":turn,"topology":label}
            try:
                with TemporaryDirectory(prefix="nats-portable-replay-") as folder:
                    async with asyncio.timeout(16):
                        row["observed"]=await transfer(left,right,Path(folder),restart=not a.without_restart,**opts)
                row["status"]="PASS"
            except Exception as exc:
                row["status"]="ORACLE_ERROR" if label=="GG" else "ERROR"
                row["error"]=type(exc).__name__+": "+str(exc)[:220]
            report["rows"].append(row)
            print(turn,label,row["status"],row.get("error",""),flush=True)
    require(sha(go)==GO and (rust is None or sha(rust)==report["rust_sha256"]),"executables changed")
    with a.report.open("x") as out:
        out.write(json.dumps(report,indent=2)+"\n")
    require(all(row["status"]=="PASS" for row in report["rows"]),"portable ReplayOriginal failed")


if __name__=="__main__":
    asyncio.run(main())
