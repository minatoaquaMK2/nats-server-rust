#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Cold upgrade from eda5714 with a real v3 snapshot and a rejected CREATE in its tail."""
import asyncio
from pathlib import Path
import zlib

from nats.js.api import StorageType
from nats.js.errors import BadRequestError, NotFoundError

from consumer_fixture import DURABLE, NAMES, STREAM, consumer_config, same, sha, staged
from verify_compaction import observe, wait_cut
from verify_log_limit import ORACLE_SHA, cli, read_image, run, validate

OTHER = "RETURNS"


def save(lab, node, stage):
    path = node.root / "store/raft.full"
    data, state, view = read_image(node)
    target = lab.out / f"{node.name}-{stage}.full.zlib"
    with target.open("xb") as f:
        f.write(zlib.compress(path.read_bytes()))
    lab.event("generation", name=node.name, stage=stage, sha256=sha(path), **view)
    return data, state


async def upgrade(lab, old):
    previous = Path(old).resolve(strict=True)
    assert sha(previous) not in (sha(staged.SERVER), ORACLE_SHA)
    for p in lab.nodes.values():
        p.cmd[0] = previous
    leader = await lab.setup(ack_wait=600)
    nodes = list(lab.nodes.values())
    nc = await lab.connect(lab.nodes[leader])
    sub = await lab.bind(nc)
    for seq in range(1, 6):
        msg = await lab.fetch(nc, sub, seq)
        if seq == 2:
            pending = msg.reply
        else:
            await lab.ack(nc, msg)
    await lab.info(nc, 5, 1, 1, 0)
    await wait_cut(lab, nc, nodes, read_image(nc.node)[2]["through"], msg.reply)
    # The historical server logged this operation, then rejected it. A
    # post-upgrade replay must not silently materialize the second durable.
    js = nc.jetstream(timeout=5)
    await js.add_stream(name=OTHER, subjects=["returns.*"], storage=StorageType.FILE, num_replicas=3)
    try:
        await js.add_consumer(OTHER, config=consumer_config())
    except BadRequestError as exc:
        same(exc.err_code, 10026)
        lab.event("rejected", previous=sha(previous), err_code=exc.err_code)
    else:
        raise AssertionError("expected the eda5714 global durable limit")
    await lab.info(nc, 5, 1, 1, 0)
    await nc.close()
    for p in nodes:
        p.stop()
        p.cmd[0] = staged.SERVER
    for p in nodes:
        data, state = save(lab, p, "legacy")
        same((state["version"], state["history"]["stream"]), (3, STREAM))
        ids = [e["log_id"]["index"] for e in data["entries"]
               if (op := e["payload"].get("Normal", {}).get("operation", {}).get("Consumer"))
               and op["stream"] == OTHER and "Create" in op["op"]]
        idx, = ids
        assert data["cut"]["through"]["index"] < idx <= data["committed"]["index"]
        validate(lab, p)
        same(lab.start(p), lab.ids[p.name])
        event = await observe(p, "pre_network_replay")
        same((event["committed"], event["applied"], event["snapshot"]),
             (data["committed"], data["committed"], data["cut"]["through"]))
        same(event["streams"][STREAM]["consumers"][DURABLE]["ack_floor"], [1, 1])
        assert not event["streams"][OTHER].get("consumers")
        lab.event("isolated", name=p.name, index=idx, record=event)
        p.stop()

    for p in nodes:
        same(lab.start(p), lab.ids[p.name])
    nc = await lab.connect(lab.nodes[sorted(NAMES - {leader})[0]])
    js = nc.jetstream(timeout=5)
    await lab.info(nc, 5, 1, 1, 0)
    try:
        await js.consumer_info(OTHER, DURABLE)
    except NotFoundError as exc:
        same(exc.err_code, 10014)
    else:
        raise AssertionError("an old rejected operation changed meaning")
    info = await js.add_consumer(OTHER, config=consumer_config())
    same((info.name, info.stream_name, info.config.num_replicas), (DURABLE, OTHER, 3))
    ack = await js.publish("returns.a", b"second")
    same((ack.stream, ack.seq), (OTHER, 1))
    sub = await js.pull_subscribe("returns.*", stream=OTHER, durable=DURABLE)
    msg, = await sub.fetch(1, timeout=5)
    same((msg.metadata.stream, msg.metadata.consumer, msg.data), (OTHER, DURABLE, b"second"))
    await lab.ack(nc, msg)
    await lab.info(nc, 5, 1, 1, 0)
    await wait_cut(lab, nc, nodes, read_image(nc.node)[2]["through"], msg.reply)
    for p in nodes:
        _, snap = save(lab, p, "both")
        same(snap["version"], 5)
        same([r["stream"] for r in snap["history"]], [STREAM, OTHER])
    await lab.duplicate(nc, pending, step="original_ack")
    await lab.info(nc, 5, 5, 0, 0)
    same(await js.delete_stream(OTHER), True)
    await lab.put(nc, 6)
    last = await lab.fetch(nc, await lab.bind(nc), 6, 6)
    await lab.ack(nc, last)
    await lab.info(nc, 6, 6, 0, 0)
    await wait_cut(lab, nc, nodes, read_image(nc.node)[2]["through"], last.reply)
    await nc.close()
    for p in nodes:
        p.stop()
        _, snap = save(lab, p, "survivor")
        same((snap["version"], snap["history"]["stream"], list(snap["state"]["streams"])),
             (3, STREAM, [STREAM]))
    for p in nodes:
        same(lab.start(p), lab.ids[p.name])
    nc = await lab.connect(nodes[0])
    await lab.info(nc, 6, 6, 0, 0)
    await lab.stream(nc, 6)
    same((await nc.jetstream(timeout=5).get_msg(STREAM, seq=6)).data, last.data)


if __name__ == "__main__":
    parser = cli(traceable=True)
    parser.add_argument("previous", help="Rust broker built from eda571400a0a89cfcf97c66d49975c04e3ccb573")
    options = parser.parse_args()
    asyncio.run(run(options.server, options.out, upgrade, options.previous, trace=options.trace))
