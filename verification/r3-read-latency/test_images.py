#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check physical images on three synthetic Linux stores over real SDK queries."""
import asyncio
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "distribution/clustered"))
from consumer_fixture import DURABLE, NAMES, STREAM, consumer_config, main, same
from nats.js.errors import ServiceUnavailableError


def capture(node):
    # An open file descriptor binds stat data to the same immutable image.
    with (node.root / "store/raft.full").open("rb") as source:
        data = source.read()
        st = os.fstat(source.fileno())
    same(data[:8], b"NR3FULL1")
    same(sha256(data[40:]).digest(), data[8:40])
    image = json.loads(data[40:])
    same(image["entries"][-1]["log_id"], image["committed"])
    return dict(inode=st.st_ino, modified_ns=st.st_mtime_ns, sha256=sha256(data).hexdigest(),
                committed=image["committed"])


async def images(lab, *, concurrent=True):
    if lab.oracle:
        raise ValueError("this test requires the native fixed R3 product")
    leader = await lab.setup()
    clients = {name: await lab.connect(lab.nodes[name]) for name in sorted(NAMES)}
    origin = clients[leader]
    js = origin.jetstream(timeout=4)
    second = "AUDIT"
    config = replace(consumer_config(), name=second, durable_name=second)
    other = await js.add_consumer(STREAM, config=config)
    same(other.name, second)
    sub = await lab.bind(origin)
    await lab.ack(origin, await lab.fetch(origin, sub, 1))
    await lab.stream(origin, 5, consumers=2)  # setup ends at a fully applied prefix

    def disks(stage):
        found = {key: capture(node) for key, node in lab.nodes.items()}
        lab.event(stage, disks=found)
        for state in found.values():
            same(state["committed"], found[leader]["committed"])
        return found

    async def read(nc, total):
        ctx = nc.jetstream(timeout=4)
        stream = await ctx.stream_info(STREAM)
        same((stream.state.messages, stream.state.last_seq, stream.state.consumer_count), (total, total, 2))
        same(stream.cluster.leader, leader)
        same(lab.current(stream, NAMES), True)
        for name, seq, created in [(DURABLE, 1, lab.created), (second, 0, other.created)]:
            row = await ctx.consumer_info(STREAM, name)
            same((row.name, row.created, row.cluster.leader), (name, created, leader))
            same(lab.current(row, NAMES), True)
            same((row.delivered.consumer_seq, row.delivered.stream_seq, row.ack_floor.consumer_seq,
                  row.ack_floor.stream_seq, row.num_pending, row.num_ack_pending),
                 (seq, seq, seq, seq, total-seq, 0))
        lab.original(nc)

    before = disks("before")
    for _ in range(4):
        if concurrent:
            await asyncio.gather(*(read(nc, 5) for nc in clients.values()))
        else:
            for nc in clients.values():
                await read(nc, 5)
    same(disks("after_36_reads"), before)
    await lab.put(origin, 6)
    await asyncio.gather(*(read(nc, 6) for nc in clients.values()))
    after = disks("after_write_and_9_reads")
    for key in clients:
        same(after[key]["committed"]["index"], before[key]["committed"]["index"] + 1)
        same(after[key]["sha256"] != before[key]["sha256"], True)
    for key in sorted(NAMES - {leader}):
        await clients[key].close()
        lab.nodes[key].stop()
    for name in [None, DURABLE, second]:
        try:
            if name is None:
                await js.stream_info(STREAM)
            else:
                await js.consumer_info(STREAM, name)
        except ServiceUnavailableError as exc:
            same((exc.code, exc.err_code), (503, 10008))
            lab.event("minority", consumer=name, code=exc.code, err_code=exc.err_code)
        else:
            raise AssertionError("INFO in a minority succeeded")
    lab.original(origin)


async def serial(lab):
    await images(lab, concurrent=False)


if __name__ == "__main__":
    if sys.argv[1:2] == ["serial"]:
        del sys.argv[1]
        main(serial)
    else:
        main(images)
