#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replicated durable acceptance. Uses three ordinary -c processes, no broker test options."""
import asyncio
import hashlib
import json
import os
import time

import nats
from nats.js.errors import ServiceUnavailableError

from consumer_fixture import DURABLE, NAMES, STREAM, body, consumer_config, main, same


def read_prefix(node):
    """Read a stopped synthetic voter's checksum-verified committed prefix only."""
    data = (node.root / "store/raft.full").read_bytes()
    same(data[:8], b"NR3FULL1")
    same(hashlib.sha256(data[40:]).digest(), data[8:40])
    image = json.loads(data[40:])
    index = image["committed"]["index"]
    committed = image["entries"][:index + 1]
    same(committed[-1]["log_id"], image["committed"])
    encoded = json.dumps(committed, sort_keys=True).encode()
    assert b"_INBOX." not in encoded
    commands = []
    for i, entry in enumerate(committed):
        same(entry["log_id"]["index"], i)
        payload = entry["payload"]
        if isinstance(payload, dict) and "Normal" in payload:
            command = payload["Normal"]["operation"]
            if "Consumer" in command:
                row = command["Consumer"]
                same((row["name"], row["stream"]), (DURABLE, STREAM))
                commands.append(row["op"])
    return dict(voter=image["voter"], committed=image["committed"], ops=commands,
                prefix=hashlib.sha256(encoded).hexdigest())


async def replay(lab, node, delivered, floor):
    """Check actual pre-network application on one original disk with both peers stopped."""
    assert all(n.proc.poll() is not None for n in lab.nodes.values())
    before = read_prefix(node)
    same(before["ops"].count("Pull"), delivered)
    assert any("Create" in op for op in before["ops"])
    same(lab.start(node), lab.ids[node.name])
    end = time.monotonic() + 7
    while time.monotonic() < end:
        for line in os.pread(node.log.fileno(), 2**20, 0).splitlines():
            if not line.startswith(b"{") or b"pre_network_replay" not in line:
                continue
            record = json.loads(line)
            if record["pid"] != node.proc.pid:
                continue
            same(record["voters"], [1, 2, 3])
            same(record["applied"], before["committed"])
            same(record["committed"], record["applied"])
            stream = record["streams"][STREAM]
            same(stream["last_seq"], 5)
            durable = stream["consumers"][DURABLE]
            same(durable["delivered"], [delivered, delivered])
            same(durable["ack_floor"], [floor, floor])
            same(durable["num_ack_pending"], delivered - floor)
            same(durable["num_pending"], 5 - delivered)
            lab.event("isolated_replay", name=node.name, record=record, **before)
            return
        await asyncio.sleep(0.04)
    raise AssertionError("voter did not replay its own committed prefix")


async def minority(lab, nc, reader, msg, seq3):
    """The current incumbent loses its final peer with a pending delivery."""
    js = nc.jetstream(timeout=4)
    try:
        await js.consumer_info(STREAM, DURABLE)
    except ServiceUnavailableError as exc:
        same((exc.code, exc.err_code), (503, 10008))
    else:
        raise AssertionError("minority served a consumer view")
    lab.event("minority", kind="info", via=nc.node.name, result="503/10008")
    try:
        await js.add_consumer(STREAM, config=consumer_config())
    except ServiceUnavailableError as exc:
        same((exc.code, exc.err_code), (503, 10008))
        lab.event("minority", kind="recreate", via=nc.node.name, result="503/10008")
    else:
        raise AssertionError("minority confirmed an idempotent create")
    for kind, operation in (
        ("ack_sync", lambda: msg.ack_sync(timeout=4)),
        ("duplicate", lambda: nc.request(seq3, b"+ACK", timeout=4)),
    ):
        try:
            response = await operation()
        except nats.errors.NoRespondersError:
            pass
        else:
            raise AssertionError(f"{kind} falsely confirmed: {response!r}")
        lab.event("minority", kind=kind, via=nc.node.name, result="503")
    try:
        response = await nc.request(f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}",
                                    b'{"batch":1,"no_wait":true}', timeout=4)
    except nats.errors.NoRespondersError:
        lab.event("minority", kind="fetch", via=nc.node.name, result="503")
    else:
        raise AssertionError(f"minority served a pull: {response!r}")
    try:
        await reader.fetch(1, timeout=4)
    except ServiceUnavailableError:
        lab.event("minority", kind="client_fetch", via=nc.node.name, result="503")
    else:
        raise AssertionError("minority returned a client delivery")
    await nc.flush(timeout=3)
    lab.original(nc)


async def failover(lab):
    leader = await lab.setup()
    old = lab.nodes[leader]
    live = NAMES - {leader}
    sessions = {}
    for seq, name in enumerate(sorted(live), 1):
        nc = await lab.connect(lab.nodes[name])
        sub = await lab.bind(nc)
        sessions[name] = (nc, sub)
        message = await lab.fetch(nc, sub, seq)
        await lab.ack(nc, message)
        same((await lab.info(nc, seq, seq, 0, 5 - seq)).cluster.leader, leader)
    await lab.duplicate(nc, message.reply)
    three = await lab.fetch(nc, sub, 3)
    # Send a real double-ACK request with an unobserved reply. Even if no
    # confirmation is received, the operation may have committed.
    await nc.publish(three.reply, b"+ACK", reply=nc.new_inbox())
    await nc.flush(timeout=3)
    lab.event("lost_reply", via=nc.node.name, subject=three.reply)
    same((await lab.info(nc, 3, 3, 0, 2)).cluster.leader, leader)
    old.proc.kill()
    same(old.proc.wait(timeout=5), -9)
    lab.event("killed", name=leader, pid=old.proc.pid)
    new = (await lab.info(nc, 3, 3, 0, 2, live)).cluster.leader
    assert new in live
    follower = next(iter(live - {new}))
    nc, sub = sessions[follower]
    same((await lab.info(nc, 3, 3, 0, 2, live)).cluster.leader, new)
    await lab.duplicate(nc, three.reply)
    await lab.info(nc, 3, 3, 0, 2, live)
    four = await lab.fetch(nc, sub, 4)
    await lab.ack(nc, four)
    same((await lab.info(nc, 4, 4, 0, 1, live)).cluster.leader, new)
    lab.original(nc)
    lab.event("resumed", old=leader, leader=new, follower=follower, client=nc.client_id,
              port=nc.connected_url.port, reconnects=nc.stats["reconnects"], seq=4)
    incumbent, reader = sessions[new]
    five = await lab.fetch(incumbent, reader, 5)
    same((await lab.info(incumbent, 5, 4, 1, 0, live)).cluster.leader, new)
    await nc.close()
    lab.nodes[follower].stop()
    if not lab.oracle:
        await minority(lab, incumbent, reader, five, three.reply)
    await incumbent.close()
    lab.nodes[new].stop()

    if not lab.oracle:
        for name in (follower, new, leader):
            node = lab.nodes[name]
            node.validate()
            lab.event("validated_read_only", name=name)
            await replay(lab, node, 3 if name == leader else 5, 3 if name == leader else 4)
            if name != leader:
                node.stop()
        # Still isolated on the original, now stale, leader.
        nc = await lab.connect(old)
        try:
            await nc.jetstream(timeout=4).consumer_info(STREAM, DURABLE)
        except ServiceUnavailableError as exc:
            same((exc.code, exc.err_code), (503, 10008))
            lab.event("stale_refused", via=leader, result="503/10008")
        else:
            raise AssertionError("stale leader answered from its replayed consumer")
    else:
        # No Rust diagnostics or Rust-specific minority contract assumed on Go.
        lab.start(old)
        nc = await lab.connect(old)
    for name in (follower, new):
        ident = lab.start(lab.nodes[name])
        if not lab.oracle:
            same(ident, lab.ids[name])
    # Go can elect the consumer group before its stream has elected a
    # leader. Establish both independently without retrying a publish.
    stream = await lab.stream(nc, 5)
    previous = await nc.jetstream(timeout=5).get_msg(STREAM, seq=5)
    same((previous.seq, previous.subject, previous.data, previous.headers.get("X-Seq")),
         (5, "events.a", body(5), "5"))
    view = await lab.info(nc, 5, 4, 1, 0)
    lab.event("recovered", stream_leader=stream.cluster.leader,
              consumer_leader=view.cluster.leader, original_message=previous.seq)
    await lab.duplicate(nc, five.reply, step="reconcile_ack")
    await lab.info(nc, 5, 5, 0, 0)
    if lab.oracle:
        # Go's metadata leader handles CREATE and LIST. Stream INFO and
        # consumer INFO can succeed before the independent metadata election.
        # Require a current read of this durable before sending CREATE once.
        context = nc.jetstream(timeout=3)
        rows = await lab.eventually(
            lambda: context.consumers_info(STREAM),
            lambda items: len(items) == 1 and items[0].name == DURABLE
            and items[0].created == lab.created and items[0].ack_floor.stream_seq == 5,
            "Go metadata after restart",
        )
        lab.event("metadata_ready", name=rows[0].name, floor=rows[0].ack_floor.stream_seq)
    created = await nc.jetstream(timeout=5).add_consumer(STREAM, config=consumer_config())
    same(created.created, lab.created)
    await lab.put(nc, 6)
    sub = await lab.bind(nc)
    six = await lab.fetch(nc, sub, 6, total=6)
    await lab.ack(nc, six)
    await lab.stream(nc, 6)
    for node in lab.nodes.values():
        view = nc if node is old else await lab.connect(node)
        await lab.info(view, 6, 6, 0, 0)
        await view.close()
    lab.event("rejoined", via=leader, confirmed=6)
    for node in lab.nodes.values():
        node.stop()
    if not lab.oracle:
        prefixes = {name: read_prefix(node) for name, node in lab.nodes.items()}
        same(sorted(p["voter"] for p in prefixes.values()), [1, 2, 3])
        same(len({p["prefix"] for p in prefixes.values()}), 1)
        for p in prefixes.values():
            same(p["ops"].count("Pull"), 6)
        lab.event("three_original_disks", prefixes=prefixes)


if __name__ == "__main__":
    main(failover)
