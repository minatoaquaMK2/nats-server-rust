#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare absolute BackOff retry timing across the public archive transport."""
from __future__ import annotations

import argparse
import asyncio
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time

import consumer_backoff as ordinary
from public_api import Server, begin, require, snapshot, upload
import public_api
from recovered_pause import GO, sha, sub

MAGIC = b"\xff\x06\x00\x00S2sTwO"
LONG_WAIT = 6.6
BACKOFF = (.23, LONG_WAIT, 1.15)
STATIC_BODY = hashlib.shake_128(b"synthetic-public-backoff-record-two").digest(4200)


async def roundtrip(src, dst, root, *, native=False, explicit=False):
    sender, destination = Server(src, root/"source"), Server(dst, root/"dest")
    sender.start()
    try:
        async with sender.connection() as c:
            await ordinary.stream(c)
            await ordinary.seed(c, ordinary.BODY, STATIC_BODY)
            response = await ordinary.configure(c, backoff=list(BACKOFF), max_deliver=5)
            require("error" not in response, response.get("error"))
            inbox = await sub(c)
            first = await ordinary.fetch(c, inbox)
            ordinary.payload(first, 1, 1)
            await first.ack_sync(timeout=2)
            first_retry_sample = ordinary.payload(await ordinary.fetch(c, inbox), 2, 1, STATIC_BODY)
            last_send = ordinary.payload(await ordinary.fetch(c, inbox), 2, 2, STATIC_BODY)
            ordinary.interval(last_send - first_retry_sample, BACKOFF[0], "source first timeout")
            before = await ordinary.info(c)
            require((before["ack_floor"]["stream_seq"], before["num_ack_pending"], before["num_redelivered"])
                    == (1, 1, 1), "fixture is not at the second delivery")
            # Put a real, observable gap before the backup. A timeout rebuilt
            # from restore time instead of the last delivery cannot pass.
            await asyncio.sleep(2.65)
            format = "native-v1" if native else "go-v2.15.4" if explicit else None
            meta, archive, chunks = await snapshot(c, ordinary.S, archive_format=format)
            require(archive.startswith(b"NRJSNP01" if native else MAGIC), "unexpected archive format")
        destination.start()
        async with destination.connection() as c:
            response = await upload(c, await begin(c, meta), archive)
            require("error" not in response, response.get("error"))
            terminal = time.monotonic()
        destination.stop(hard=True)
        destination.start()
        async with destination.connection() as c:
            state = await ordinary.info(c)
            config = state["config"]
            require((config.get("backoff"), config["ack_wait"], config["max_deliver"])
                    == ([ordinary.ns(x) for x in BACKOFF], ordinary.ns(BACKOFF[0]), 5),
                    "schedule normalization or finite attempt bound changed")
            require((state["ack_floor"]["stream_seq"], state["delivered"]["stream_seq"],
                     state["delivered"]["consumer_seq"], state["num_ack_pending"],
                     state["num_redelivered"], state["num_pending"], state["num_waiting"])
                    == (1, 2, 3, 1, 1, 0, 0), "durable counters changed after restore/restart")
            inbox = await sub(c)
            await ordinary.queue(c, inbox, seconds=8)
            m = await inbox.next_msg(timeout=9)
            third = ordinary.payload(m, 2, 3, STATIC_BODY)
            elapsed = third - last_send
            resumed = third - terminal
            # Stock Go's local consumer storage encodes timestamps to seconds.
            # Leave room for that loss of precision without allowing either
            # the first step or a newly restarted 6.6s countdown to pass.
            early = 1.05 if sha(dst) == GO else .09
            require(LONG_WAIT - early <= elapsed <= LONG_WAIT + .68,
                    f"absolute retry was {elapsed:.3f}s from original delivery")
            require(resumed <= LONG_WAIT - 1.25,
                    f"countdown was re-anchored: {resumed:.3f}s after terminal ACK")
            m = await ordinary.fetch(c, inbox, wait=3)
            fourth = ordinary.payload(m, 2, 4, STATIC_BODY)
            ordinary.interval(fourth - third, BACKOFF[2], "post-restore tail timeout")
            await m.ack_sync(timeout=2)
            final = await ordinary.info(c)
            require((final["ack_floor"]["stream_seq"], final["num_ack_pending"], final["num_redelivered"])
                    == (2, 0, 0), "confirmed ACK did not clear restored delivery")
        return {
            "archive": "native-v1" if native else "go-framed",
            "terminal_ack_then_sigkill": True,
            "chunks": chunks,
            "schedule_ns": [ordinary.ns(x) for x in BACKOFF],
            "max_deliver": 5,
            "before_ack_floor": 1,
            "restored_attempts": [3, 4],
            "confirmed_ack_floor": 2,
            "timing": {"since_original_ms": round(elapsed*1000), "since_terminal_ms": round(resumed*1000),
                       "tail_ms": round((fourth-third)*1000)},
        }
    finally:
        sender.stop()
        destination.stop()


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    go = args.go.resolve(strict=True)
    rust = args.rust.resolve(strict=True) if args.rust else None
    require(sha(go) == GO and (rust is None or sha(rust) != GO)
            and args.repeat > 0 and not args.report.exists() and version("nats-py") == "2.17.0",
            "pinned executables and nats-py, and fresh report")
    result = {"go_sha256": GO, "rust_sha256": sha(rust) if rust else None,
              "tools": {"fixture_sha256": sha(__file__), "helper_sha256": sha(public_api.__file__),
                        "ordinary_sha256": sha(ordinary.__file__), "nats_py": version("nats-py")}, "rows": []}
    modes = {"GG": (go, go, {})}
    if rust:
        modes.update({"GR": (go, rust, {}), "RG": (rust, go, {"explicit": True}),
                      "RR": (rust, rust, {}), "RR-native": (rust, rust, {"native": True})})
    for turn in range(1, args.repeat+1):
        for label, (source, dest, kwargs) in modes.items():
            row = {"round": turn, "topology": label}
            try:
                with TemporaryDirectory(prefix="nats-portable-backoff-") as folder:
                    async with asyncio.timeout(19):
                        row["observed"] = await roundtrip(source, dest, Path(folder), **kwargs)
                row["status"] = "PASS"
            except Exception as exc:
                row["status"] = "ORACLE_ERROR" if label == "GG" else "ERROR"
                row["error"] = type(exc).__name__+": "+str(exc)[:220]
            result["rows"].append(row)
            print(turn, label, row["status"], row.get("error", ""), flush=True)
    require(sha(go) == GO and (rust is None or sha(rust) == result["rust_sha256"]), "executable changed")
    with args.report.open("x") as output:
        output.write(json.dumps(result, indent=2)+"\n")
    require(all(row["status"] == "PASS" for row in result["rows"]), "portable BackOff did not pass")


if __name__ == "__main__":
    asyncio.run(main())

