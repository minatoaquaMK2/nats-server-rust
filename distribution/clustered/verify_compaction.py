#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise real OpenRaft compaction, loss of a voter, snapshot recovery and cold replay."""
import asyncio
import base64
import hashlib
import json
import os
import time

import nats
from nats.js.errors import ServiceUnavailableError

from consumer_fixture import DURABLE, NAMES, STREAM, body, same
from verify_log_limit import cli, inspect, read_image, run, validate


def payload(seq, large):
    suffix = bytes(range(256)) * 384 if large and seq > 5 else b""
    return body(seq) + suffix


def headers(seq):
    result = {"X-Seq": str(seq)}
    if seq > 5:
        result["Nats-Msg-Id"] = f"record-{seq}"
    return result


async def publish(nc, seq, large=False, duplicate=False):
    ack = await nc.jetstream(timeout=5).publish(
        "events.a", payload(seq, large), headers=headers(seq))
    same((ack.stream, ack.seq, bool(ack.duplicate)), (STREAM, seq, duplicate))


async def deliver(lab, nc, sub, seq, large=False):
    if seq > 5:
        await publish(nc, seq, large)
    msg, = await sub.fetch(1, timeout=5)
    meta = msg.metadata
    same((msg.subject, msg.data, msg.headers), ("events.a", payload(seq, large), headers(seq)))
    same((meta.stream, meta.consumer, meta.num_delivered, meta.num_pending),
         (STREAM, DURABLE, 1, max(5 - seq, 0)))
    same((meta.sequence.stream, meta.sequence.consumer), (seq, seq))
    lab.original(nc)
    return msg


async def kept(nc, indices, large):
    for i in indices:
        original = await nc.jetstream(timeout=5).get_msg(STREAM, seq=i)
        same((original.seq, original.subject, original.data, original.headers),
             (i, "events.a", payload(i, large), headers(i)))


async def empty(nc):
    response = await nc.request(f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}",
                                b'{"batch":1,"no_wait":true}', timeout=5)
    same((response.headers["Status"], response.data, response.reply), ("404", b"", ""))


def check_cut(lab, node, last, hole, large):
    data, image, view = read_image(node)
    stream = image["state"]["streams"][STREAM]
    same((stream["seq"], len(stream["messages"])), (last, last))
    # Check every retained body, header and sequence, including the gap, on
    # all three disks independently of GET, which may be forwarded.
    digest = hashlib.sha256()
    for i in range(1, last + 1):
        msg = stream["messages"][str(i)]
        content = base64.b64decode(msg["data"], validate=True)
        hdr = base64.b64decode(msg["headers"], validate=True)
        same((msg["subject"], content), ("events.a", payload(i, large)))
        for key, val in headers(i).items():
            assert f"{key}: {val}".encode() in hdr.split(b"\r\n")
        digest.update(i.to_bytes(8, "big") + hdr + content + msg["time"].to_bytes(8, "big"))
    c = stream["consumers"][DURABLE]
    same((c["delivery"], c["cursor"], c["floor"], c["stream_floor"], list(c["pending"])),
         (last, last, hole - 1, hole - 1, [str(hole)]))
    history = image["history"]
    folded = len(history.get("receipts", []))
    same(folded + len(history["issued"]), last)
    if last > 4096:
        same(image["version"], 4)
        assert folded > 0
    assert view["purged"] > 0 and view["records"] < 4096
    if last > 4096:
        assert view["purged"] > 3 * 4096
    lab.event("verified_cut", name=node.name, delivered=last, floor=hole - 1, pending=hole,
              folded=folded, snapshot=data["cut"]["through"], message_digest=digest.hexdigest(),
              **view)
    return digest.hexdigest()


async def observe(node, phase):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        for line in os.pread(node.log.fileno(), 4 << 20, 0).splitlines():
            if line.startswith(b"{") and phase.encode() in line:
                event = json.loads(line)
                if event["pid"] == node.proc.pid and event["phase"] == phase:
                    return event
        assert node.proc.poll() is None, (node.name, "exited waiting for", phase)
        await asyncio.sleep(0.04)
    raise AssertionError(f"{node.name} missing {phase} in this process")


async def before_network(lab, node, delivered, hole):
    assert all(n.proc.poll() is not None for n in lab.nodes.values())
    validate(lab, node)
    data, _, view = read_image(node)
    same(lab.start(node), lab.ids[node.name])
    record = await observe(node, "pre_network_replay")
    same(record["voters"], [1, 2, 3])
    same(record["committed"], data["committed"])
    same(record["applied"], data["committed"])
    same(record["snapshot"], data["cut"]["through"])
    stream = record["streams"][STREAM]
    same(stream["last_seq"], delivered)
    c = stream["consumers"][DURABLE]
    same((c["delivered"], c["ack_floor"], c["num_ack_pending"], c["num_pending"]),
         ([delivered] * 2, [hole - 1] * 2, 1, 0))
    lab.event("isolated_replay", name=node.name, record=record, **view)


async def refused(lab, nc, outstanding, confirmed):
    await asyncio.sleep(2)
    before = read_image(nc.node)[0]["committed"]
    for kind, subject, content in [
        ("pending_ack", outstanding, b"+ACK"),
        ("duplicate_ack", confirmed, b"+ACK"),
        ("pull", f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}", b'{"batch":1,"no_wait":true}'),
    ]:
        try:
            reply = await nc.request(subject, content, timeout=5)
        except nats.errors.NoRespondersError:
            lab.event("minority", kind=kind, status=503)
        else:
            raise AssertionError(f"minority answered {kind}: {reply!r}")
    for kind, subject in [("info", f"$JS.API.CONSUMER.INFO.{STREAM}.{DURABLE}"),
                          ("publish", "events.a")]:
        r = await nc.request(subject, b"{}" if kind == "info" else b"uncommitted", timeout=5)
        result = json.loads(r.data)
        assert not {"seq", "success", "stream", "delivered"} & result.keys()
        same((result["error"]["code"], result["error"]["err_code"]), (503, 10008))
        lab.event("minority", kind=kind, status=503)
    lab.original(nc)
    same(read_image(nc.node)[0]["committed"], before)
    lab.event("unchanged_commit", name=nc.node.name, committed=before)


async def wait_cut(lab, nc, members, target, confirmed):
    # A completed confirmation can precede the asynchronous snapshot build.
    # Drive the next normal policy boundary with fresh, duplicate ACKs.
    for i in range(281):
        if i % 8 == 0:
            views = [inspect(n) for n in members]
            if all(v["purged"] >= target for v in views):
                lab.event("past_cut", through=target, duplicate_acks=i, images=views)
                return
        if i == 280:
            break
        response = await nc.request(confirmed, b"+ACK", timeout=5)
        same((response.data, response.headers, response.reply), (b"", None, ""))
    raise AssertionError(f"committed prefix not reclaimed by both voters: {views!r}")
async def exercise_cluster(lab, last, hole, large):
    leader = await lab.setup(ack_wait=7200)
    old = lab.nodes[leader]
    lag, other = (lab.nodes[name] for name in sorted(NAMES - {leader}))
    nc = await lab.connect(old)
    sub = await lab.bind(nc)
    lag.stop()
    offline = read_image(lag)[0]
    live = NAMES - {lag.name}
    await lab.info(nc, 0, 0, 0, 5, live)
    lab.event("offline", name=lag.name, committed=offline["committed"])
    measured_log_bytes = 0
    for seq in range(1, last + 1):
        msg = await deliver(lab, nc, sub, seq, large)
        if seq == 1:
            confirmed = msg.reply
        if seq == hole:
            outstanding = msg.reply
        else:
            r = await msg.ack_sync(timeout=5)
            same((r.data, r.headers, r.reply), (b"", None, ""))
        if seq > 5:
            measured_log_bytes += len(json.dumps(list(payload(seq, large)), separators=(",", ":")))
        if seq in (1, hole, 4096, 4097, last) or seq % (10 if large else 512) == 0:
            view = inspect(old)
            lab.event("progress", seq=seq, confirmed=seq - int(seq >= hole),
                      encoded_payload_bytes=measured_log_bytes, **view)
            if large and seq == 20:
                # These entries alone are far below the 128-log automatic cut.
                assert 0 < view["purged"] < view["through"] < 127, view
            same((await lab.info(nc, seq, min(seq, hole - 1), int(seq >= hole),
                                 max(5 - seq, 0), live)).cluster.leader, leader)
    if large:
        assert measured_log_bytes > 16 << 20
    await empty(nc)
    await lab.stream(nc, last, live)
    target = inspect(old)["through"]
    assert target > offline["committed"]["index"] + 128
    await wait_cut(lab, nc, [old, other], target, confirmed)
    await lab.info(nc, last, hole - 1, 1, 0, live)
    first = check_cut(lab, old, last, hole, large)
    same(check_cut(lab, other, last, hole, large), first)
    same(read_image(lag)[0], offline)
    same(lab.start(lag), lab.ids[lag.name])
    same((await observe(lag, "pre_network_replay"))["applied"], offline["committed"])
    transfer = await observe(lag, "installed_route_snapshot")
    assert transfer["applied"]["index"] >= target
    if large:
        assert transfer["bytes"] > 3 << 20
    lab.event("installed", name=lag.name, record=transfer, old_commit=offline["committed"])
    reader = await lab.connect(lag)
    same((await lab.info(reader, last, hole - 1, 1, 0)).cluster.leader, leader)
    same(check_cut(lab, lag, last, hole, large), first)
    same(read_image(lag)[0]["cut"]["through"], transfer["applied"])
    samples = sorted({1, 5, 6, last // 2, hole - 1, hole, hole + 1, last})
    await kept(reader, samples, large)
    sessions = {}
    for peer in (lag, other):
        conn = reader if peer is lag else await lab.connect(peer)
        sessions[peer.name] = (conn, await lab.bind(conn))
    await nc.close()
    old.proc.kill()
    same(old.proc.wait(timeout=5), -9)
    lab.event("killed", name=leader, pid=old.proc.pid)
    live = NAMES - {leader}
    new = (await lab.info(reader, last, hole - 1, 1, 0, live)).cluster.leader
    follower, = live - {new}
    nc, sub = sessions[follower]
    same((await lab.info(nc, last, hole - 1, 1, 0, live)).cluster.leader, new)
    await lab.duplicate(nc, confirmed)
    await empty(nc)
    await kept(nc, samples, large)
    # The newest message's ID is still within the default dedup window.
    await publish(nc, last, large, duplicate=True)
    await lab.ack(nc, await deliver(lab, nc, sub, last + 1))
    await lab.info(nc, last + 1, hole - 1, 1, 0, live)
    await empty(nc)
    lab.original(nc)
    lab.event("resumed", leader=new, old=leader, follower=follower, client=nc.client_id,
              port=nc.connected_url.port, reconnects=nc.stats["reconnects"], seq=last + 1)
    incumbent, _ = sessions[new]
    await lab.info(incumbent, last + 1, hole - 1, 1, 0, live)
    await nc.close()
    lab.nodes[follower].stop()
    await refused(lab, incumbent, outstanding, confirmed)
    await incumbent.close()
    lab.nodes[new].stop()
    for name in (follower, new, leader):
        node = lab.nodes[name]
        await before_network(lab, node, last if name == leader else last + 1, hole)
        if name != leader:
            node.stop()
    nc = await lab.connect(old)
    try:
        await nc.jetstream(timeout=5).consumer_info(STREAM, DURABLE)
    except ServiceUnavailableError as exc:
        same((exc.code, exc.err_code), (503, 10008))
        lab.event("isolated_refused", name=leader)
    else:
        raise AssertionError("old minority answered from a local snapshot")
    for name in (follower, new):
        same(lab.start(lab.nodes[name]), lab.ids[name])
    await lab.stream(nc, last + 1)
    await lab.info(nc, last + 1, hole - 1, 1, 0)
    await kept(nc, samples, large)
    await kept(nc, [last + 1], False)
    await empty(nc)
    await lab.duplicate(nc, outstanding, step="reconcile_hole")
    await lab.info(nc, last + 1, last + 1, 0, 0)
    await lab.duplicate(nc, confirmed)
    await lab.ack(nc, await deliver(lab, nc, await lab.bind(nc), last + 2))
    await empty(nc)
    await lab.stream(nc, last + 2)
    for node in lab.nodes.values():
        peer = nc if node is old else await lab.connect(node)
        await lab.info(peer, last + 2, last + 2, 0, 0)
        await peer.close()
    lab.event("rejoined", floor=last + 2, messages=last + 2, acknowledged_hole=hole)


async def beyond_4096(lab):
    await exercise_cluster(lab, last=4105, hole=2, large=False)


if __name__ == "__main__":
    options = cli(traceable=True).parse_args()
    asyncio.run(run(options.server, options.out, beyond_4096, trace=options.trace))
