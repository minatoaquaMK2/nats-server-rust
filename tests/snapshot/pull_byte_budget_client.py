#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Use unmodified nats-py for a JetStream byte-budget request and later fetch."""
import argparse
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from nats.js.api import ConsumerConfig
from public_api import encode, require, subscription_barrier
import public_api
from recovered_pause import GO, one, sha, sub

STREAM, DURABLE = "ORDERS", "WORKER"
TOPIC = "orders.new"
NEXT = f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}"
BODY = bytes(range(256)) * 15


async def roundtrip(_server, c):
    js = c.jetstream()
    await js.add_stream(name=STREAM, subjects=[TOPIC], storage="file")
    await js.add_consumer(STREAM, ConsumerConfig(durable_name=DURABLE, ack_policy="explicit"))
    for n in (1, 2, 3):
        ack = await js.publish(TOPIC, BODY + bytes([n]))
        require(ack.seq == n, "ordinary binary publication")

    # nats-py fetch() has no max_bytes parameter. Use its unmodified
    # low-level publish and receive on the public NEXT subject. The two
    # ordinary data frames are still standard nats-py Msg objects.
    total = 12_000
    replies = await sub(c)
    try:
        opts = {"batch": 2, "expires": 2_000_000_000, "max_bytes": total}
        await c.publish(NEXT, encode(opts), reply=replies.subject)
        await subscription_barrier(c)
        for n in (1, 2):
            m = await replies.next_msg(timeout=2.5)
            require(m.subject == TOPIC and m.data == BODY + bytes([n]), "ordinary message body")
            require(not m.headers and m.metadata.sequence.stream == n, "ordinary stream sequence")
            total -= len(m.subject.encode()) + len(m.reply.encode()) + len(m.data)
            ack = await m.ack_sync(timeout=1.5)
            require(not ack.data and not ack.headers, "normal explicit ACK confirmation")
        terminal = await replies.next_msg(timeout=2.5)
        require(not terminal.data and not terminal.reply and total > 0, "metadata-only completion")
        require(terminal.headers == {"Status": "409", "Description": "Batch Completed",
                                    "Nats-Pending-Messages": "0", "Nats-Pending-Bytes": str(total)},
                f"expected exact residual budget headers: {terminal.headers}")
    finally:
        await replies.unsubscribe()
    d = await js.consumer_info(STREAM, DURABLE)
    require((d.ack_floor.stream_seq, d.num_ack_pending, d.num_waiting, d.num_pending) == (2, 0, 0, 1),
            "completed request didn't over-consume or leave an outstanding waiter")

    worker = await js.pull_subscribe(TOPIC, durable=DURABLE, stream=STREAM)
    [third] = await worker.fetch(batch=1, timeout=2.5)
    require(third.data == BODY + b"\x03" and third.metadata.sequence.stream == 3,
            "ordinary unbounded fetch can resume")
    await third.ack_sync(timeout=1.5)
    d = await js.consumer_info(STREAM, DURABLE)
    require((d.ack_floor.stream_seq, d.num_ack_pending, d.num_pending) == (3, 0, 0),
            "ordinary ACK floor progressed")
    return {"binary_bytes_per_record": len(BODY) + 1, "budget_messages": 2, "byte_remainder_exact": True,
            "terminal": 409, "resumed_stream_seq": 3, "last_ack_floor": 3}


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, required=True)
    p.add_argument("--rust", type=Path)
    p.add_argument("--repeat", type=int, default=1)
    p.add_argument("--report", type=Path, required=True)
    a = p.parse_args()
    g = a.go.resolve()
    r = a.rust.resolve() if a.rust else None
    require(sha(g) == GO and (r is None or sha(r) != GO) and a.repeat > 0 and not a.report.exists(),
            "pinned distinct binaries and fresh report")
    require(version("nats-py") == "2.17.0", "use the pinned official nats-py client")
    out = {"go_sha256": GO, "rust_sha256": sha(r) if r else None, "nats_py": version("nats-py"),
           "source_sha256": sha(__file__), "helper_sha256": sha(public_api.__file__), "rows": []}
    for n in range(1, a.repeat + 1):
        row = {"round": n}
        for label, exe in (("go", g), ("rust", r)):
            if exe is None or "go_error" in row:
                break
            with TemporaryDirectory(prefix="nats-ordinary-byte-budget-client-") as folder:
                try:
                    row[label] = await one(exe, roundtrip, Path(folder))
                except Exception as e:
                    row[label + "_error"] = (type(e).__name__ + ": " + str(e))[:180]
        row["status"] = ("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if r is None else
                         "CANDIDATE_ERROR" if "rust_error" in row else
                         "MATCH" if row["go"] == row["rust"] else "DIFFERENT")
        out["rows"].append(row)
        print(n, row["status"], row.get("go_error", ""), row.get("rust_error", ""), flush=True)
    require(sha(g) == GO and (r is None or sha(r) == out["rust_sha256"]), "binary changed")
    a.report.write_text(json.dumps(out, indent=2) + "\n")
    require(all(row["status"] in ("ORACLE_OK", "MATCH") for row in out["rows"]), "real client check failed")


if __name__ == "__main__":
    asyncio.run(main())
