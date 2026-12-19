#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the real limit on the old binary and recover the same three stopped disks."""
import asyncio
from pathlib import Path

from consumer_fixture import ORACLE_SHA, same, sha, staged
from verify_compaction import observe
from verify_log_limit import cli, exercise, read_image, run, validate


async def legacy(lab, old):
    previous = Path(old).resolve(strict=True)
    assert sha(previous) not in (sha(staged.SERVER), ORACLE_SHA)
    lab.event("previous", sha256=sha(previous))
    for node in lab.nodes.values():
        node.cmd[0] = previous
    leader, token = await exercise(lab, True)
    for nc in lab.connections:
        await nc.close()
    await asyncio.sleep(0.5)
    for node in lab.nodes.values():
        if node.proc.poll() is None:
            node.stop()
        lab.event("old_exit", name=node.name, returncode=node.proc.returncode)
        node.cmd[0] = staged.SERVER
    # Check each original generation and require no mutation on validation.
    for node in lab.nodes.values():
        before, _, state = read_image(node)
        validate(lab, node)
        same(state["magic"], "NR3FULL1")
        same(read_image(node)[0], before)
        same(lab.start(node), lab.ids[node.name])
        record = await observe(node, "pre_network_replay")
        same(record["applied"], before["committed"])
        same(record["committed"], before["committed"])
        same(record["snapshot"], before["committed"])
        after, _, new = read_image(node)
        same(after["cut"]["purged"], before["committed"])
        same(after["entries"], before["entries"][state["through"] + 1:])
        same(new["magic"], "NR3SNAP2")
        assert new["records"] < state["records"]
        lab.event("repacked_alone", name=node.name, before=state, after=new, record=record)
        node.stop()
    for node in lab.nodes.values():
        same(lab.start(node), lab.ids[node.name])
    nc = await lab.connect(lab.nodes[leader])
    await lab.stream(nc, 5)
    await lab.info(nc, 1, 1, 0, 4)
    await lab.duplicate(nc, token)
    await lab.put(nc, 6)
    sub = await lab.bind(nc)
    for i in range(2, 7):
        await lab.ack(nc, await lab.fetch(nc, sub, i, total=6))
    await lab.info(nc, 6, 6, 0, 0)
    await lab.stream(nc, 6)
    lab.original(nc)


if __name__ == "__main__":
    parser = cli(traceable=True)
    parser.add_argument("previous", help="Rust 861f2431 reference broker, built from the accepted source")
    options = parser.parse_args()
    asyncio.run(run(options.server, options.out, legacy, options.previous, trace=options.trace))
