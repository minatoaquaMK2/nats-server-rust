# SPDX-License-Identifier: Apache-2.0
"""Cross-VM checks on fresh, explicitly provisioned Linux brokers."""
import asyncio
import hashlib
import json
import time
import zlib

import nats

from consumer_fixture import DURABLE, NAMES, STREAM, record, same
from verify_compaction import check_cut, deliver, empty, kept, publish
from verify_log_limit import read_image

LAST = 46
HOLE = 2


def group(manifest):
    members = [{k: host[k] for k in ("name", "listen", "client", "key", "cert_sha256")}
               for host in sorted(manifest["members"], key=lambda m: m["name"])]
    data = json.dumps(dict(version=3, cluster="triple", members=members), separators=(",", ":"))
    return "full-v1:private-v3:" + hashlib.sha256(data.encode()).hexdigest()


def image(lab, peer, label=None):
    import base64
    # Decode a copy from this guest's actual disk with the local compaction
    # reader. No network GET can substitute a leader's state for a follower's.
    response = peer.call("image")
    compressed = base64.b64decode(response["payload"], validate=True)
    raw = zlib.decompress(compressed)
    same(hashlib.sha256(raw).hexdigest(), response["sha256"])
    peer.root = lab.temp / ("copy-" + peer.name)
    folder = peer.root / "store"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "raft.full").write_bytes(raw)
    data, state, view = read_image(peer)
    same((data["voter"], data["group"]), ("ABC".index(peer.name)+1, group(peer.manifest)))
    if label:
        artifact = lab.out / f"{peer.name}-{label}.full.zlib"
        assert not artifact.exists()
        artifact.write_bytes(compressed)
        record(lab.out / "images.jsonl", node=peer.name, file=artifact.name, sha256=response["sha256"],
               group=data["group"], committed=data["committed"], **view)
    return data, state, view


async def observe(node, phase):
    end = time.monotonic() + 18
    while time.monotonic() < end:
        for line in node.logs().splitlines():
            if line.startswith(b"{") and phase.encode() in line:
                event = json.loads(line)
                if event["pid"] == node.pid and event["phase"] == phase:
                    return event
        assert node.status()["rc"] is None, (node.name, phase)
        await asyncio.sleep(.05)
    raise TimeoutError((node.name, phase))


async def wait_cut(lab, nc, peers, target, confirmed):
    for i in range(281):
        if i % 12 == 0 or i == 280:
            views = [image(lab, p)[2] for p in peers]
            if all(v["purged"] >= target for v in views):
                lab.event("compacted", through=target, images=views, duplicate_acks=i)
                return
        if i != 280:
            response = await nc.request(confirmed, b"+ACK", timeout=5)
            same((response.data, response.headers, response.reply), (b"", None, ""))
    raise AssertionError(f"both voters did not reclaim the committed prefix: {views!r}")


async def refused(lab, nc, pending, confirmed):
    await asyncio.sleep(2)
    before = image(lab, nc.node, "minority-before")[0]["committed"]
    for kind, subject, body in [
        ("pending_ack", pending, b"+ACK"),
        ("duplicate_ack", confirmed, b"+ACK"),
        ("pull", f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}", b'{"batch":1,"no_wait":true}'),
    ]:
        try:
            result = await nc.request(subject, body, timeout=5)
        except nats.errors.NoRespondersError:
            lab.event("minority", kind=kind, status=503)
        else:
            raise AssertionError((kind, result))
    for kind, subject, body in [
        ("consumer_info", f"$JS.API.CONSUMER.INFO.{STREAM}.{DURABLE}", b"{}"),
        ("stream_info", f"$JS.API.STREAM.INFO.{STREAM}", b"{}"),
        ("get", f"$JS.API.STREAM.MSG.GET.{STREAM}", b'{"seq":1}'),
        ("publish", "events.a", b"must-not-commit"),
    ]:
        result = json.loads((await nc.request(subject, body, timeout=5)).data)
        assert not {"stream", "seq", "message", "success", "delivered", "state"} & result.keys()
        same((result["error"]["code"], result["error"]["err_code"]), (503, 10008))
        lab.event("minority", kind=kind, status=503)
    lab.original(nc)
    same(image(lab, nc.node, "minority-after")[0]["committed"], before)
    lab.event("unchanged_commit", node=nc.node.name, committed=before)


async def replay(lab, node, delivered):
    for p in lab.peers:
        assert p.status()["rc"] is not None
    node.validate("replay", True, trace=True)
    data, _, view = image(lab, node, "before-replay")
    node.start()
    event = await observe(node, "pre_network_replay")
    same((event["applied"], event["committed"], event["snapshot"], event["voters"]),
         (data["committed"], data["committed"], data["cut"]["through"], [1, 2, 3]))
    stream = event["streams"][STREAM]
    durable = stream["consumers"][DURABLE]
    same((stream["last_seq"], durable["delivered"], durable["ack_floor"],
          durable["num_ack_pending"], durable["num_pending"]),
         (delivered, [delivered]*2, [HOLE-1]*2, 1, 0))
    assert "ESTAB" not in node.status("isolated-replay")["sockets"]
    lab.event("isolated_replay", name=node.name, record=event, **view)
    conn = await lab.connect(node)
    try:
        await conn.jetstream(timeout=5).consumer_info(STREAM, DURABLE)
    except nats.js.errors.ServiceUnavailableError as err:
        same((err.code, err.err_code), (503, 10008))
        lab.event("isolated_refused", name=node.name, code=err.code)
    else:
        raise AssertionError("isolated disk answered from a snapshot")
    return conn


async def exercise(lab):
    clients, leader, durable = await lab.boot()
    same(leader, durable)
    other_name, lag_name = sorted(NAMES - {leader})
    old, other, lag = [lab.nodes[n] for n in (leader, other_name, lag_name)]
    nc = clients[other_name]
    sub = await lab.bind(nc)
    await clients[lag_name].close()
    lag.stop()
    start = image(lab, lag, "stopped")[0]
    live = NAMES - {lag_name}
    await lab.mesh("one-stopped", live)
    await lab.info(nc, 0, 0, 0, 5, live)
    lab.event("offline", name=lag_name, committed=start["committed"])

    for seq in range(1, LAST+1):
        msg = await deliver(lab, nc, sub, seq, True)
        if seq == HOLE:
            pending = msg.reply
        else:
            await lab.ack(nc, msg)
            if seq == 1:
                confirmed = msg.reply
    await empty(nc)
    await lab.stream(nc, LAST, live)
    same((await lab.info(nc, LAST, HOLE-1, 1, 0, live)).cluster.leader, leader)
    target = image(lab, old)[2]["through"]
    assert target > start["committed"]["index"] + 128
    await wait_cut(lab, nc, [old, other], target, confirmed)
    digests = set()
    for p in [old, other]:
        image(lab, p, "compacted")
        digests.add(check_cut(lab, p, LAST, HOLE, True))
    same(len(digests), 1)
    same(image(lab, lag)[0], start)
    lag.validate("lagging", True, trace=True)
    lag.start()
    same((await observe(lag, "pre_network_replay"))["applied"], start["committed"])
    installed = await observe(lag, "installed_route_snapshot")
    assert installed["applied"]["index"] >= target and installed["bytes"] > 3 << 20
    lab.event("installed", name=lag_name, record=installed, old_commit=start["committed"])
    await lab.mesh("caught-up")
    reader = await lab.connect(lag)
    same((await lab.info(reader, LAST, HOLE-1, 1, 0)).cluster.leader, leader)
    data = image(lab, lag, "installed")[0]
    same(data["cut"]["through"], installed["applied"])
    same({check_cut(lab, lag, LAST, HOLE, True)}, digests)
    samples = [1, HOLE, 3, 5, 6, LAST//2, LAST]
    await kept(reader, samples, True)

    sessions = {lag_name: (reader, await lab.bind(reader)), other_name: (nc, sub)}
    await clients[leader].close()
    old.stop(kill=True)
    lab.event("killed", name=leader, pid=old.pid)
    live = NAMES - {leader}
    await lab.mesh("survivors", live)
    new = (await lab.info(reader, LAST, HOLE-1, 1, 0, live)).cluster.leader
    same((await lab.stream(reader, LAST, live)).cluster.leader, new)
    follower, = live - {new}
    nc, sub = sessions[follower]
    same((await lab.info(nc, LAST, HOLE-1, 1, 0, live)).cluster.leader, new)
    await lab.duplicate(nc, confirmed)
    await empty(nc)
    await kept(nc, samples, True)
    await publish(nc, LAST, True, duplicate=True)
    await lab.ack(nc, await deliver(lab, nc, sub, LAST+1))
    await lab.info(nc, LAST+1, HOLE-1, 1, 0, live)
    await empty(nc)
    lab.original(nc)
    lab.event("resumed", before=leader, after=new, via=follower, client=nc.client_id,
              reconnects=nc.stats["reconnects"], ip=nc.node.ip, seq=LAST+1)
    incumbent, _ = sessions[new]
    await lab.info(incumbent, LAST+1, HOLE-1, 1, 0, live)
    await nc.close()
    lab.nodes[follower].stop()
    await refused(lab, incumbent, pending, confirmed)
    await incumbent.close()
    lab.nodes[new].stop()

    for name in (follower, new, leader):
        node = lab.nodes[name]
        nc = await replay(lab, node, LAST if name == leader else LAST+1)
        if node != old:
            await nc.close()
            node.stop()
    for name in (follower, new):
        lab.nodes[name].start()
    await lab.mesh("original-disks")
    await lab.stream(nc, LAST+1)
    await lab.info(nc, LAST+1, HOLE-1, 1, 0)
    await kept(nc, samples, True)
    await kept(nc, [LAST+1], False)
    await empty(nc)
    await lab.duplicate(nc, pending, step="reconcile_hole")
    await lab.info(nc, LAST+1, LAST+1, 0, 0)
    await lab.duplicate(nc, confirmed)
    await lab.ack(nc, await deliver(lab, nc, await lab.bind(nc), LAST+2))
    await empty(nc)
    await lab.stream(nc, LAST+2)
    for p in lab.peers:
        reader = nc if p == old else await lab.connect(p)
        await lab.info(reader, LAST+2, LAST+2, 0, 0)
        await reader.close()
        image(lab, p, "final")
    for p in lab.peers:
        p.stop()
    lab.event("rejoined", floor=LAST+2, messages=LAST+2, acknowledged_hole=HOLE)
