#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare the old hard stop with the same ordinary R3 workload after compaction."""
import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import shutil
from pathlib import Path
import sys
import tempfile
from importlib.metadata import version

import nats

from consumer_fixture import Lab, ORACLE_SHA, sha, same, staged


def read_image(node):
    raw = (node.root / "store/raft.full").read_bytes()
    magic = raw[:8].decode()
    same(hashlib.sha256(raw[40:]).digest(), raw[8:40])
    assert len(raw) <= (16 << 20) + 40
    if magic == "NR3FULL1":
        data = json.loads(raw[40:])
        assert "cut" not in data
        first, state = 0, None
    else:
        same(magic, "NR3SNAP2")
        head, payload = raw[40:].split(b"\n", 1)
        data = json.loads(head)
        cut = data["cut"]
        same(cut["version"], 2)
        same(hashlib.sha256(payload).hexdigest(), cut["digest"])
        record = json.loads(payload)
        same((record["version"], record["group"]), (1, data["group"]))
        same(record["meta"]["last_log_id"], cut["through"])
        state = json.loads(record["state"])
        first = cut["purged"]["index"] + 1 if cut["purged"] else 0
        assert first <= cut["through"]["index"] + 1 <= data["committed"]["index"] + 1
    rows = data["entries"]
    assert len(rows) <= 4096
    for i, entry in enumerate(rows, first):
        same(entry["log_id"]["index"], i)
    for key in [data["committed"]] + ([cut["through"]] if state is not None else []):
        if key["index"] == first - 1:
            same(key, cut["purged"])
        else:
            same(key, rows[key["index"] - first]["log_id"])
    return data, state, dict(magic=magic, size=len(raw), records=len(rows), purged=first - 1,
                             through=data["committed"]["index"], voter=data["voter"])


def inspect(node):
    return read_image(node)[2]


async def exercise(lab, expect_limit):
    name = await lab.setup()
    leader = lab.nodes[name]
    nc = await lab.connect(leader)
    sub = await lab.bind(nc)
    one = await lab.fetch(nc, sub, 1)
    await lab.ack(nc, one)
    await lab.info(nc, 1, 1, 0, 4)
    start = inspect(leader)
    lab.event("before", leader=name, **start)
    # An already settled, valid ACK must still cross a fresh majority.
    # Every one appends a real command yet the consumer state stays tiny.
    confirmations = 0
    for k in range(1, 4113):
        try:
            r = await nc.request(one.reply, b"+ACK", timeout=6)
        except (nats.errors.Error, asyncio.TimeoutError) as exc:
            if not expect_limit:
                raise
            lab.event("refused", completed=confirmations, error=repr(exc))
            break
        same((r.data, r.headers, r.reply), (b"", None, ""))
        confirmations += 1
        if k % 512 == 0:
            lab.original(nc)
            lab.event("progress", completed=k, **inspect(leader))
    state = inspect(leader)
    lab.event("after", leader=name, completed=confirmations, **state)
    same(state["through"], start["through"] + confirmations)
    if expect_limit:
        same(state["magic"], "NR3FULL1")
        same(state["records"], 4096)
        same(state["through"], 4095)
        same(confirmations, 4095 - start["through"])
        assert confirmations < 4112
        return name, one.reply
    same(confirmations, 4112)
    assert state["through"] > 4096 and state["records"] < 4096
    assert state["magic"] == "NR3SNAP2" and state["purged"] > 0
    await lab.info(nc, 1, 1, 0, 4)
    await lab.put(nc, 6)
    msg = await lab.fetch(nc, sub, 2, total=6)
    await lab.ack(nc, msg)
    await lab.info(nc, 2, 2, 0, 4)
    lab.original(nc)


def validate(lab, node):
    """Inspect an original stopped disk without claiming a lock or changing a file."""
    node.validate()
    if lab.trace:
        from verify_default import trace_validation
        output = lab.out / ("validation-" + node.name)
        output.mkdir()
        trace_validation(node, "existing", output)
        lab.event("validation_trace", name=node.name, sha256=sha(output / "existing.strace"))


async def run(server, out, scenario, *args, trace=False):
    if trace and not shutil.which("strace"):
        print("blocked: requested read-only syscall checks require strace", file=sys.stderr)
        sys.exit(77)
    staged.SERVER = server.resolve(strict=True)
    digest = sha(staged.SERVER)
    assert digest != ORACLE_SHA
    same(version("nats-py"), "2.17.0")
    out.mkdir(mode=0o700)
    async with contextlib.AsyncExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        lab = Lab(root, stack, out, False)
        lab.trace = trace
        lab.event("begin", scenario=scenario.__name__, sha256=digest, nats_py=version("nats-py"),
                  script=sha(sys.argv[0]), arguments=list(args))
        try:
            await asyncio.wait_for(scenario(lab, *args), timeout=4200)
            for nc in lab.connections:
                await nc.close()
            for node in lab.nodes.values():
                if node.proc.poll() is None:
                    node.stop()
            same(list(root.rglob("jetstream-rust")), [])
            lab.event("PASS", scenario=scenario.__name__)
        finally:
            for node in lab.nodes.values():
                (out / (node.name + ".log")).write_bytes(os.pread(node.log.fileno(), 4 << 20, 0))


def cli(*, traceable=False):
    if not __debug__:
        sys.exit("assertions must be enabled")
    if sys.platform != "linux":
        print("blocked: R3 process tests require Linux", file=sys.stderr)
        sys.exit(77)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("server", type=Path)
    p.add_argument("out", type=Path)
    if traceable:
        p.add_argument("--trace", action="store_true", help="also trace -t on each stopped original disk")
    return p


if __name__ == "__main__":
    parser = cli()
    parser.add_argument("--expect-limit", action="store_true",
                        help="require the exact 4096-entry stop of the old reference binary")
    options = parser.parse_args()
    asyncio.run(run(options.server, options.out, exercise, options.expect_limit))
