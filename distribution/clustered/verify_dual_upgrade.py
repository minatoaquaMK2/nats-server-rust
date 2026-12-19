#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replay a real v5 snapshot and rejected per-stream CREATE on the original disks."""
import asyncio
from pathlib import Path

from nats.js.api import StorageType
from nats.js.errors import BadRequestError, NotFoundError

from consumer_fixture import DURABLE, NAMES, STREAM, SUBJECT, body, consumer_config, same, sha, staged
from verify_compaction import observe, wait_cut
from verify_log_limit import ORACLE_SHA, cli, read_image, run, validate
from verify_stream_upgrade import OTHER, save

SECOND = "AUDIT"
SUBJECTS = {STREAM: SUBJECT, OTHER: "returns.*"}


def config(name):
    c = consumer_config()
    c.name = c.durable_name = name
    c.ack_wait = 600
    return c


async def position(lab, nc, stream, name, head, floor, pending, remaining):
    js = nc.jetstream(timeout=5)
    c = await lab.eventually(lambda: js.consumer_info(stream, name),
                             lambda i: lab.current(i, NAMES), f"{stream}/{name}")
    same((c.stream_name, c.name, c.config.num_replicas), (stream, name, 3))
    same((c.delivered.consumer_seq, c.delivered.stream_seq, c.ack_floor.consumer_seq,
          c.ack_floor.stream_seq, c.num_ack_pending, c.num_pending),
         (head, head, floor, floor, pending, remaining))
    lab.event("position", stream=stream, durable=name, head=head, floor=floor,
              pending=pending, remaining=remaining, created=str(c.created))
    return c.created


async def checked_replay(lab, p):
    data, state = save(lab, p, "old-v5")
    same(state["version"], 5)
    same([(h["stream"], h["name"]) for h in state["history"]],
         [(k, DURABLE) for k in sorted(SUBJECTS)])
    tail = [(e["log_id"], op) for e in data["entries"]
            if (op := e["payload"].get("Normal", {}).get("operation", {}).get("Consumer"))
            and "Create" in op["op"]]
    (entry, op), = tail
    same((op["stream"], op["name"], op["op"]["Create"]["scope"]), (STREAM, SECOND, "stream"))
    assert data["cut"]["through"]["index"] < entry["index"] <= data["committed"]["index"]
    validate(lab, p)
    same(lab.start(p), lab.ids[p.name])
    event = await observe(p, "pre_network_replay")
    same((event["committed"], event["applied"], event["snapshot"]),
         (data["committed"], data["committed"], data["cut"]["through"]))
    same(sorted(event["streams"]), sorted(SUBJECTS))
    for name, seq, floor in [(STREAM, 5, 1), (OTHER, 1, 0)]:
        cursors = event["streams"][name]["consumers"]
        same(list(cursors), [DURABLE])
        c = cursors[DURABLE]
        same((c["delivered"], c["ack_floor"], c["num_ack_pending"], c["num_pending"]),
             ([seq]*2, [floor]*2, 1, 0))
    lab.event("isolated", node=p.name, rejected=entry, record=event)
    p.stop()


async def upgrade(lab, old):
    previous = Path(old).resolve(strict=True)
    assert sha(previous) not in (sha(staged.SERVER), ORACLE_SHA)
    nodes = list(lab.nodes.values())
    for p in nodes:
        p.cmd[0] = previous
    leader = await lab.setup(ack_wait=600)
    nc = await lab.connect(lab.nodes[leader])
    js = nc.jetstream(timeout=5)
    sub = await lab.bind(nc)
    for seq in range(1, 6):
        m = await lab.fetch(nc, sub, seq)
        if seq == 2:
            work = m.reply
        else:
            await lab.ack(nc, m)
    await lab.info(nc, 5, 1, 1, 0)
    await js.add_stream(name=OTHER, subjects=[SUBJECTS[OTHER]], storage=StorageType.FILE, num_replicas=3)
    await js.add_consumer(OTHER, config=config(DURABLE))
    ack = await js.publish("returns.a", b"other")
    same((ack.stream, ack.seq), (OTHER, 1))
    sub = await js.pull_subscribe(SUBJECTS[OTHER], stream=OTHER, durable=DURABLE)
    other, = await sub.fetch(1, timeout=5)
    same((other.metadata.stream, other.metadata.consumer, other.data), (OTHER, DURABLE, b"other"))
    original = await position(lab, nc, OTHER, DURABLE, 1, 0, 1, 0)
    await wait_cut(lab, nc, nodes, read_image(nc.node)[2]["through"], m.reply)

    try:
        await js.add_consumer(STREAM, config=config(SECOND))
    except BadRequestError as exc:
        same(exc.err_code, 10026)
        lab.event("rejected", previous=sha(previous), err_code=exc.err_code)
    else:
        raise AssertionError("expected the old per-stream durable limit")
    await lab.info(nc, 5, 1, 1, 0)
    await nc.close()
    for p in nodes:
        p.stop()
        p.cmd[0] = staged.SERVER
    for p in nodes:
        await checked_replay(lab, p)

    for p in nodes:
        same(lab.start(p), lab.ids[p.name])
    nc = await lab.connect(lab.nodes[sorted(NAMES - {leader})[0]])
    js = nc.jetstream(timeout=5)
    await lab.info(nc, 5, 1, 1, 0)
    same(await position(lab, nc, OTHER, DURABLE, 1, 0, 1, 0), original)
    try:
        await js.consumer_info(STREAM, SECOND)
    except NotFoundError as e:
        same(e.err_code, 10014)
    else:
        raise AssertionError("the old rejected CREATE became successful")

    # Re-submit the very same request through new ingress. Use both names
    # on both streams to expose any aliasing by just stream or just durable.
    births, tokens = {}, {}
    for name, subject in SUBJECTS.items():
        created = await js.add_consumer(name, config=config(SECOND))
        births[name] = created.created
        sub = await js.pull_subscribe(subject, stream=name, durable=SECOND)
        msg, = await sub.fetch(1, timeout=5)
        same((msg.metadata.stream, msg.metadata.consumer, msg.metadata.sequence.stream, msg.data),
             (name, SECOND, 1, body(1) if name == STREAM else b"other"))
        tokens[name] = msg.reply
        if name == STREAM:
            await lab.ack(nc, msg)
    await lab.info(nc, 5, 1, 1, 0)
    await position(lab, nc, OTHER, DURABLE, 1, 0, 1, 0)
    await position(lab, nc, STREAM, SECOND, 1, 1, 0, 4)
    await position(lab, nc, OTHER, SECOND, 1, 0, 1, 0)
    await wait_cut(lab, nc, nodes, read_image(nc.node)[2]["through"], tokens[STREAM])
    await nc.close()
    for p in nodes:
        p.stop()
        _, state = save(lab, p, "new-v6")
        same(state["version"], 6)
        same(state["history"]["retired"], [])
        same([(h["stream"], h["name"]) for h in state["history"]["entries"]],
             [(s, d) for s in sorted(SUBJECTS) for d in sorted((DURABLE, SECOND))])

    for p in nodes:
        same(lab.start(p), lab.ids[p.name])
    nc = await lab.connect(nodes[2])
    await lab.info(nc, 5, 1, 1, 0)
    await lab.stream(nc, 5, consumers=2)
    same(await position(lab, nc, STREAM, SECOND, 1, 1, 0, 4), births[STREAM])
    same(await position(lab, nc, OTHER, SECOND, 1, 0, 1, 0), births[OTHER])
    await lab.duplicate(nc, work, step="v5_work")
    await lab.info(nc, 5, 5, 0, 0)
    same(await position(lab, nc, OTHER, DURABLE, 1, 0, 1, 0), original)
    await lab.duplicate(nc, tokens[OTHER], step="v6_other")
    await position(lab, nc, OTHER, SECOND, 1, 1, 0, 0)
    await position(lab, nc, OTHER, DURABLE, 1, 0, 1, 0)
    await lab.duplicate(nc, other.reply, step="v5_other")
    await position(lab, nc, OTHER, DURABLE, 1, 1, 0, 0)
    same(await nc.jetstream(timeout=5).delete_consumer(STREAM, SECOND), True)
    await lab.stream(nc, 5)
    await lab.info(nc, 5, 5, 0, 0)
    same(await position(lab, nc, OTHER, SECOND, 1, 1, 0, 0), births[OTHER])


if __name__ == "__main__":
    parser = cli(traceable=True)
    parser.add_argument("previous", help="broker built from 462b2f4dd6a76f3adc9efe31fb1c3151e97fd890")
    args = parser.parse_args()
    asyncio.run(run(args.server, args.out, upgrade, args.previous, trace=args.trace))
