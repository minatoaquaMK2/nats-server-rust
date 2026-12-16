#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise a pending explicit-ACK message after public backup/restore and abrupt exit."""
from __future__ import annotations
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import tempfile

from nats.js.api import ConsumerConfig
from public_api import Server, snapshot, begin, upload, require
from go_interop import ORACLE_SHA, MAGIC


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def body(seq):
    # Deterministic incompressible data exercises several archive chunks on both engines.
    return b"\x00\xff\r\n" + hashlib.shake_256(bytes([seq])).digest(2048)


def summary(ci):
    return (ci.ack_floor.stream_seq, ci.ack_floor.consumer_seq,
            ci.delivered.stream_seq, ci.delivered.consumer_seq,
            ci.num_ack_pending, ci.num_pending)


async def position(c, expected):
    state = summary(await c.jetstream().consumer_info("PENDING", "RESUME"))
    require(state == expected, ("unexpected durable position", state, expected))
    return state


async def pull(c):
    return await c.jetstream().pull_subscribe("items", stream="PENDING", durable="RESUME")


async def receive(sub, seq, deliveries, consumer_seq):
    m, = await sub.fetch(1, timeout=3.0)
    meta = m.metadata
    fields = (meta.sequence.stream, meta.num_delivered, meta.sequence.consumer)
    require(fields == (seq, deliveries, consumer_seq), ("delivery counters", fields))
    require(m.data == body(seq), "delivery payload mismatch")
    require(m.headers["Ordinal"] == str(seq), "delivery header mismatch")
    return m


async def put(c, seq):
    ack = await c.jetstream().publish("items", body(seq),
                                      headers={"Ordinal": str(seq)})
    require(ack.seq == seq, ("publish sequence", ack.seq, seq))


async def check(cwd, writer, reader, attempts):
    src = Server(writer, cwd / "source")
    dst = Server(reader, cwd / "target")
    record = {"attempts_at_capture": attempts}
    try:
        src.start()
        async with src.connection() as c:
            js = c.jetstream()
            await js.add_stream(name="PENDING", subjects=["items"], storage="file")
            await put(c, 1)
            await put(c, 2)
            cfg = ConsumerConfig(durable_name="RESUME", ack_wait=0.75, ack_policy="explicit")
            await js.add_consumer("PENDING", cfg)
            sub = await pull(c)
            first = await receive(sub, 1, 1, 1)
            await first.ack_sync(timeout=2)
            for n in range(1, attempts + 1):
                await receive(sub, 2, n, n+1)
            expected = (1, 1, 2, attempts+1, 1, 0)
            record["source"] = await position(c, expected)
            meta, image, _ = await snapshot(c, "PENDING")
            require(image.startswith(MAGIC), "expected portable Go archive framing")
        dst.start()
        async with dst.connection() as c:
            result = await upload(c, await begin(c, meta), image)
            require("error" not in result, result)
            dst.stop(hard=True)
        dst.start()
        async with dst.connection() as c:
            record["recovered"] = await position(c, expected)
            sub = await pull(c)
            again = await receive(sub, 2, attempts+1, attempts+2)
            await again.ack_sync(timeout=2)
            record["acked"] = await position(c, (2, attempts+2, 2, attempts+2, 0, 0))
            await put(c, 3)
            following = await receive(sub, 3, 1, attempts+3)
            await following.ack_sync(timeout=2)
            record["next"] = await position(c, (3, attempts+3, 3, attempts+3, 0, 0))
        dst.stop()
        dst.start()
        async with dst.connection() as c:
            record["second_restart"] = await position(c, record["next"])
        return record
    finally:
        src.stop()
        dst.stop()


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("rust", type=Path)
    p.add_argument("go", type=Path)
    p.add_argument("--report", type=Path, required=True)
    args = p.parse_args()
    binaries = {"G": args.go.resolve(strict=True), "R": args.rust.resolve(strict=True)}
    digests = {k: digest(path) for k, path in binaries.items()}
    require(digests["G"] == ORACLE_SHA, "unpinned oracle")
    results = {}
    failures = []
    for pair in ("GG", "RR", "GR", "RG"):
        for n in (1, 2):
            label = f"{pair}.{n}"
            with tempfile.TemporaryDirectory(prefix="nats-ack-transfer-") as root:
                try:
                    results[label] = await check(Path(root), binaries[pair[0]], binaries[pair[1]], n)
                    print("PASS", label, flush=True)
                except Exception as err:
                    print("FAILED", label, type(err).__name__, str(err)[:350], flush=True)
                    results[label] = {"failure": type(err).__name__ + ": " + str(err)[:350]}
                    failures.append(label)
    require(digests == {k: digest(path) for k, path in binaries.items()}, "binary changed")
    with args.report.open("x") as f:
        json.dump(dict(go_sha256=digests["G"], rust_sha256=digests["R"],
                       script_sha256=digest(Path(__file__)), cases=results, failed=failures), f, indent=2)
        f.write("\n")
    require(not failures, f"failed {failures}")


if __name__ == "__main__":
    asyncio.run(main())
