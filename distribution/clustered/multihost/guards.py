# SPDX-License-Identifier: Apache-2.0
"""Operator mistakes on synthetic, independently addressed deployments."""
import asyncio
import copy
import json

import nats
from nats.js.api import StorageType
from nats.js.errors import NotFoundError, ServiceUnavailableError

from consumer_fixture import STREAM, SUBJECT, same
from lab import authority, certificate, unpack


def reject(node, label, file, bad, original):
    node.call("files", **{file: bad})
    try:
        node.validate(label, False, trace=True)
        if node.status()["pid"] is not None:
            assert node.status()["rc"] is not None
    finally:
        node.call("files", **{file: original})


def preflight(lab):
    p = lab.nodes["A"]
    manifest = "server.conf.r3.json"
    original = json.dumps(p.manifest)
    permit = p.identity["key"] + "\n"
    seed = (lab.temp / "A.seed").read_text()
    reject(p, "missing-manifest", manifest, None, original)
    reject(p, "missing-seed", "server.conf.r3.seed", None, seed)
    reject(p, "foreign-seed", "server.conf.r3.seed", (lab.temp / "B.seed").read_text(), seed)
    reject(p, "missing-permit", "server.conf.r3.seed.init", None, permit)
    reject(p, "foreign-permit", "server.conf.r3.seed.init", lab.nodes["B"].identity["key"]+"\n", permit)
    bad = copy.deepcopy(p.manifest)
    bad["version"] = 2
    reject(p, "old-version", manifest, json.dumps(bad), original)
    for label, field, value in [
        ("mismatched-cert", "cert_sha256", "a1"*32),
        ("reused-key", "key", lab.nodes["C"].identity["key"]),
        ("wrong-listener", "listen", "10.77.0.11:6223"),
    ]:
        bad = copy.deepcopy(p.manifest)
        bad["members"][0][field] = value
        reject(p, label, manifest, json.dumps(bad), original)
    for label, before, after in [
        ("client-not-local", "10.77.0.11:4222", "10.77.0.22:4222"),
        ("wrong-peer", "10.77.0.33:6222", "10.77.0.44:6222"),
        ("route-optional", "verify: true", "verify: false"),
        ("duplicate-option", "verify: true", "verify: false, verify: true"),
    ]:
        changed = p.conf.replace(before, after)
        assert changed != p.conf
        reject(p, label, "server.conf", changed, p.conf)
    foreign = lab.temp / "unrelated"
    foreign.mkdir()
    authority(foreign)
    reject(p, "wrong-ca", "ca.pem", (foreign / "ca.pem").read_text(), (lab.temp / "ca.pem").read_text())
    p.validate("restored", True, trace=True)
    lab.event("preflight_refused", node=p.name, cases=14)
    for port in (p.client, p.route):
        result = p.call("occupied", port=port)
        trace = unpack(result.pop("trace"))
        (lab.out / f"{p.name}-occupied-{port}.strace").write_bytes(trace)
        assert result["unchanged"] and 0 < result["rc"] < 126, result
        assert any(b"bind(" in line and b"EADDRINUSE" in line
                   and f"htons({port})".encode() in line for line in trace.splitlines())
        p.validate(f"after-occupied-{port}", True, trace=True)
        lab.event("occupied", node=p.name, port=port, **result)


async def core_and_unavailable(lab, nc, stage):
    subject = "core.isolated"
    inbox = await nc.subscribe(subject)
    await nc.flush()
    await nc.publish(subject, b"solo")
    same((await inbox.next_msg(timeout=2)).data, b"solo")
    await inbox.unsubscribe()
    js = nc.jetstream(timeout=4)
    try:
        await js.add_stream(name=STREAM, subjects=[SUBJECT], storage=StorageType.FILE, num_replicas=3)
    except ServiceUnavailableError as err:
        same((err.code, err.err_code), (503, 10008))
    else:
        raise AssertionError("unexpected stream creation without a trusted quorum")
    msg = await nc.request("events.a", b"uncommitted", timeout=5,
                           headers={"Nats-Expected-Stream": STREAM})
    reply = json.loads(msg.data)
    assert not {"stream", "seq", "success"} & reply.keys()
    same((reply["error"]["code"], reply["error"]["err_code"]), (503, 10008))
    lab.original(nc)
    lab.event("isolated_core", node=nc.node.name, stage=stage, create=503, publish=503,
              client=nc.client_id)


async def separate(lab, fault):
    """Two independently valid configs disagree. Neither can make a pair."""
    a, b, c = lab.peers
    divergent = copy.deepcopy(c.manifest)
    if fault == "renewed-cert":
        # A valid replacement under the very same issuer, matching C's IP.
        # C pins the new leaf. A and B still pin the original.
        changed = certificate(lab.temp, "C-renewed", c.ip)
        assert changed != c.identity["cert_sha256"]
        divergent["members"][2]["cert_sha256"] = changed
        c.call("files", **{"cert.pem": (lab.temp / "C-renewed.pem").read_text(),
                           "key.pem": (lab.temp / "C-renewed.key").read_text()})
    elif fault == "roster":
        # The A-C addresses, certificates and signing keys agree completely.
        # Only the third (offline) member's client address differs.
        divergent["members"][1]["client"] = b.ip + ":4223"
    else:
        raise AssertionError(fault)
    c.call("files", **{"server.conf.r3.json": json.dumps(divergent)})
    # The driver must verify the leaf C now serves to its own clients.
    # A and B retain the original pins, including their original C entry.
    c.manifest = divergent
    c.identity, = (v for v in divergent["members"] if v["name"] == c.name)
    same(a.manifest, b.manifest)
    assert c.manifest != a.manifest
    if fault == "renewed-cert":
        assert c.identity["cert_sha256"] != a.manifest["members"][2]["cert_sha256"]
    (lab.out / "C-divergent.json").write_text(json.dumps(divergent, indent=2))
    c.validate("separately-valid", True, trace=True)
    a.start()
    original = await lab.connect(a)
    await core_and_unavailable(lab, original, "first")
    c.start()
    outside = await lab.connect(c)
    sub = await outside.subscribe("core.test")
    await outside.flush()
    await asyncio.sleep(3.5)
    await core_and_unavailable(lab, original, fault)
    await core_and_unavailable(lab, outside, fault)
    for p in [a, c]:
        p.status("distinct-rosters")
    await original.publish("core.test", b"separate")
    await original.flush()
    try:
        await sub.next_msg(timeout=.8)
    except nats.errors.TimeoutError:
        pass
    else:
        raise AssertionError("Core message crossed deployments")
    await outside.close()
    c.stop()
    # C never received a committed membership. A previous one-use claim
    # cannot authorize repeating bootstrap, even on this unchanged disk.
    for mode in ("check", "start"):
        error = c.validate("no-commit-" + mode, False, trace=True, serve=mode == "start")
        assert "not an initialized matching voter" in error, error
        lab.event("no_commit", node=c.name, mode=mode, reason=error)
    b.start()
    await lab.mesh("valid-pair", {"A", "B"})
    js = original.jetstream(timeout=5)

    async def fresh():
        try:
            await js.stream_info(STREAM)
        except NotFoundError as err:
            same(err.err_code, 10059)
            return True
        raise AssertionError("an isolated create survived")

    await lab.eventually(fresh, bool, "valid pair")
    await js.add_stream(name=STREAM, subjects=[SUBJECT], storage=StorageType.FILE, num_replicas=3)
    await lab.put(original, 1)
    await lab.stream(original, 1, {"A", "B"}, consumers=0)
    lab.original(original)
    lab.event("valid_pair", fault=fault, seq=1, via=a.name, client=original.client_id,
              reconnects=original.stats["reconnects"])
    await original.close()
    a.stop()
    b.stop()


def used_disk(lab):
    peer = lab.nodes["A"]
    bad = copy.deepcopy(peer.manifest)
    bad["members"][1]["client"] = lab.nodes["B"].ip + ":4223"
    reject(peer, "changed-roster", "server.conf.r3.json", json.dumps(bad), json.dumps(peer.manifest))
    reject(peer, "reissued-permit", "server.conf.r3.seed.init", peer.identity["key"] + "\n", None)
    for fault in ("missing-image", "checksum", "missing-identity", "missing-marker", "replacement"):
        for mode in ("check", "start"):
            message = peer.validate(fault + "-" + mode, False, fault=fault, serve=mode == "start")
            assert message.startswith("nats-server:"), message
            if fault == "checksum":
                assert "damaged or unsupported full image" in message, message
            lab.event("disk_refused", node=peer.name, fault=fault, mode=mode, reason=message)
    peer.validate("after-negative", True, trace=True)
    lab.event("existing_disk_checked", node=peer.name)
