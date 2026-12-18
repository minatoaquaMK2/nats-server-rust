#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Linux-only, real clustered nats-server. No test flags, readiness files or fake backend."""
import base64
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "parity"))
from js_cases import answer, get, put
from topology_cases import failover
from wire import LOCAL, Message, Wire, check, enc, ports, publish, same

OWNER = "NATS_R3_LOCAL_OWNER"
STREAM = dict(name="CASE", subjects=["events.>"], storage="file", num_replicas=3)


def snapshot(directory):
    return sorted((str(p.relative_to(directory)), p.stat().st_ino, p.stat().st_mtime_ns,
                   hashlib.sha256(p.read_bytes()).digest() if p.is_file() else None)
                  for p in directory.rglob("*"))


def unavailable(client, subject, payload=b"", header=b""):
    reply = client.request(subject, payload, header)
    check(not reply.header, f"{subject}: expected explicit JSON error, got {reply!r}")
    data = json.loads(reply.body)
    same(data.get("error", {}).get("code"), 503, subject)
    check(data["error"].get("description") and not {"seq", "stream", "success"} & data.keys(),
          f"{subject}: unexpected success or empty error {data}")
    same(client.flush(), [], "duplicate response")


class Node:
    def __init__(self, root, client, routes, index):
        self.name = "ABC"[index]
        self.root = root / self.name
        self.root.mkdir(mode=0o700)
        self.client, self.route = client, routes[index]
        seeds = [f"nats-route://{LOCAL}:{port}" for port in routes if port != self.route]
        self.config = self.root / "parity.conf"
        self.config.write_text(f'''server_name: {self.name}
jetstream {{ store_dir: "store" }}
cluster {{
 name: triple
 listen: "{LOCAL}:{self.route}"
 routes: {json.dumps(seeds)}
 pool_size: -1
 compression: off
}}
''')
        self.cmd = [SERVER, "-a", LOCAL, "-p", str(client), "-c", self.config]
        self.env = dict(os.environ, **{OWNER: str(root / "owner")})
        self.proc = None
        self.log = tempfile.TemporaryFile()

    def validate(self, *args, ok=True, env=None):
        before = snapshot(self.root.parent)
        result = subprocess.run([*self.cmd, *args, "-t"], env=self.env if env is None else env,
                                cwd=self.root, capture_output=True, timeout=4)
        same(result.returncode, 0 if ok else 1, result.stderr[-500:])
        same(snapshot(self.root.parent), before, "validation changed files")

    def reject(self):
        before = snapshot(self.root.parent)
        result = subprocess.run(self.cmd, cwd=self.root, env=self.env, capture_output=True, timeout=4)
        same(result.returncode, 1, "inconsistent store admitted")
        same(snapshot(self.root.parent), before, "failed startup changed state")

    def launch(self):
        self.proc = subprocess.Popen(self.cmd, cwd=self.root, env=self.env, stdin=subprocess.DEVNULL,
                                     stdout=self.log, stderr=subprocess.STDOUT)

    def start(self):
        self.launch()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                self.log.seek(0)
                raise AssertionError(f"{self.name} exited before Core INFO: {self.log.read()[-600:]!r}")
            try:
                with self.connect() as wire:
                    same(wire.info["server_name"], self.name)
                    return wire.info
            except ConnectionRefusedError:
                time.sleep(0.01)
        raise TimeoutError(f"{self.name} Core did not answer before peers started")

    def connect(self):
        sock = socket.create_connection((LOCAL, self.client), timeout=1)
        try:
            return Wire(sock).connect(no_responders=True)
        except BaseException:
            sock.close()
            raise

    def stop(self):
        self.proc.terminate()
        same(self.proc.wait(timeout=3), 0, "SIGTERM exit")
        for port in [self.client, self.route]:
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind((LOCAL, port))
                probe.listen()

    def close(self):
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)
        self.log.close()


class Deployment(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = root = Path(work.name)
        owner = root / "owner"
        owner.mkdir(mode=0o700)
        subprocess.run([PROVISION, owner], cwd=root, check=True, timeout=4)
        chosen = ports(6)
        self.nodes = [Node(root, chosen[i], chosen[3:], i) for i in range(3)]
        for node in self.nodes:
            self.addCleanup(node.close)
        self.first = self.nodes[0]


class Waiting(Deployment):
    def test_first_core_before_peers(self):
        node = self.first
        info = node.start()
        self.assertFalse(info.get("jetstream"))
        with node.connect() as sub, node.connect() as pub:
            same(sub.flush(b"SUB early.* 1\r\n"), [])
            same(pub.flush(publish("early.core", b"abc\x00")), [])
            same(sub.event(), Message("early.core", "1", body=b"abc\x00"))
            same(pub.flush(b"SUB _INBOX.core 2\r\n" +
                           publish("early.rpc", b"ping", "_INBOX.core")), [])
            same(sub.event(), Message("early.rpc", "1", "_INBOX.core", body=b"ping"))
            sub.send(publish("_INBOX.core", b"pong"))
            same(pub.event(), Message("_INBOX.core", "2", body=b"pong"))
        node.stop()

    def test_no_jetstream_while_waiting(self):
        node = self.first
        node.start()
        with node.connect() as c:
            unavailable(c, "$JS.API.INFO")
            unavailable(c, "$JS.API.STREAM.CREATE.CASE", enc(STREAM))
            unavailable(c, "$JS.API.STREAM.INFO.CASE")
            unavailable(c, "$JS.API.STREAM.MSG.GET.CASE", enc({"seq": 1}))
            unavailable(c, "events.a", b"uncommitted")
            unavailable(c, "events.b", b"with header", b"NATS/1.0\r\nNats-Msg-Id: a\r\n\r\n")
            with node.connect() as sub:
                same(sub.flush(b"SUB events.* seen\r\n"), [])
                unavailable(c, "events.b", b"explicit", b"NATS/1.0\r\nNats-Expected-Stream: CASE\r\n\r\n")
                same(sub.event().body, b"explicit", "Core delivery was suppressed")
        node.stop()
        self.assertFalse(list(self.root.rglob("jetstream-rust")))
        self.assertFalse(list(self.root.rglob("raft.full")))

    def test_sigterm_interrupts_enrollment_and_releases_both_ports(self):
        node = self.first
        first_id = node.start()["server_id"]
        with node.connect(), socket.create_connection((LOCAL, node.route), timeout=1) as stalled:
            stalled.sendall(b"NR")
            node.stop()
        same(node.start()["server_id"], first_id, "resumed identity")
        node.stop()

    def test_cancel_while_claim_is_busy(self):
        import fcntl

        node = self.first
        data = node.root / "store"
        data.mkdir(mode=0o700)
        fd = os.open(data, os.O_RDONLY | os.O_DIRECTORY)
        self.addCleanup(os.close, fd)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = snapshot(self.root)
        node.launch()
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            try:
                with socket.create_connection((LOCAL, node.client), timeout=0.2):
                    node.stop()
                    same(snapshot(self.root), before, "busy claim consumed state")
                    return
            except ConnectionRefusedError:
                time.sleep(0.005)
        self.fail("did not reserve listeners while claiming the store")

    def test_invalid_owner_or_store_never_falls_back(self):
        node = self.first
        root = node.env[OWNER]
        for bad in ["", "../owner", root + ".missing"]:
            node.env[OWNER] = bad
            node.validate(ok=False)
            node.reject()
        del node.env[OWNER]
        node.reject()
        node.env[OWNER] = root
        with socket.socket() as busy:
            busy.bind((LOCAL, node.route))
            busy.listen()
            node.reject()
        data = node.root / "store"
        data.mkdir(mode=0o700)
        for entry in ["raft.full", "jetstream-rust", "unknown"]:
            foreign = data / entry
            foreign.write_bytes(b"untouched")
            node.validate(ok=False)
            node.reject()
            foreign.unlink()
        data.rmdir()
        data.symlink_to(self.nodes[1].root, target_is_directory=True)
        node.validate(ok=False)
        node.reject()
        self.assertFalse((node.root / "store.r3.identity").exists())

    def test_empty_fenced_disk_cannot_be_reassigned(self):
        # Before founding, an original data directory is still empty. Losing
        # the separate identity must not make that disk available to B.
        a, b, _ = self.nodes
        a.start()
        a.stop()
        (a.root / "store.r3.identity").rename(a.root / "saved-identity")
        b.config.write_text(b.config.read_text().replace('"store"', json.dumps(str(a.root / "store"))))
        b.validate(ok=False)
        b.reject()
        a.validate(ok=False)
        a.reject()

    def test_preflight_never_binds_or_writes(self):
        node = self.first
        with contextlib.ExitStack() as held:
            for member in self.nodes:
                for port in [member.client, member.route]:
                    sock = held.enter_context(socket.socket())
                    sock.bind((LOCAL, port))
                    sock.listen()
            node.validate()
            node.validate("--name=A", ok=False)
            node.validate("--addr=0.0.0.0", ok=False)
            node.validate("--test_reload", node.config, ok=False)
            node.validate(env={k: v for k, v in node.env.items() if k != OWNER}, ok=False)
            node.validate(env={**node.env, OWNER: ""}, ok=False)
            for suffix in [".r3.json", ".r3.seed", ".r3.seed.used"]:
                pin = Path(str(node.config) + suffix)
                pin.write_bytes(b"incomplete")
                node.validate(ok=False)
                node.reject()
                pin.unlink()


def converged(node, *, create=False, expected=None, current=None):
    deadline = time.monotonic() + 14
    last = None
    while time.monotonic() < deadline:
        with node.connect() as c:
            c.sock.settimeout(5)
            path, payload = ("CREATE", enc(STREAM)) if create else ("INFO", b"")
            view = answer(c, f"$JS.API.STREAM.{path}.CASE", payload)
        last = view.get("error") or view.get("cluster")
        if "error" in view:
            same(view["error"]["code"], 503, "only retry unavailable metadata")
        else:
            peers = {p["name"] for p in view["cluster"]["replicas"] if p["current"]}
            if expected is not None:
                same(view["state"]["messages"], expected)
            if current is None or len(peers) == current:
                return view["cluster"]["leader"]
        time.sleep(0.1)
    raise TimeoutError(f"{node.name} did not converge: {last}")


def listeners(node):
    # Check the actual listening socket inodes, including the route that
    # changes protocols. A close/rebind at the same endpoint would differ.
    sockets = {}
    for row in Path(f"/proc/{node.proc.pid}/net/tcp").read_text().splitlines()[1:]:
        fields = row.split()
        port = int(fields[1].split(":")[1], 16)
        if fields[3] == "0A" and port in [node.client, node.route]:
            sockets[port] = fields[9]
    same(set(sockets), {node.client, node.route})
    return sockets


def replay(node, previous):
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        buf = os.pread(node.log.fileno(), 262144, 0)
        for line in buf.splitlines():
            if line.startswith(b"{") and b"pre_network_replay" in line:
                record = json.loads(line)
                if record["pid"] != node.proc.pid:
                    continue
                check(record["committed"] is not None, "no committed prefix")
                same(record["applied"], record["committed"])
                same(record["voters"], [1, 2, 3])
                stream = record["streams"]["CASE"]
                same(stream["last_seq"], 1)
                digest = hashlib.sha256(base64.b64encode(previous)).hexdigest()
                same(stream["sample"]["body_b64_sha256"], digest)
                return
        time.sleep(0.04)
    raise TimeoutError("missing disk replay while the other two servers are offline")


class Cluster(Deployment):
    def test_stalled_enrollment_expires_without_replacing_core(self):
        a, b, c = self.nodes
        a.start()
        original = listeners(a)
        with a.connect() as early, socket.create_connection((LOCAL, a.route), timeout=1) as stalled:
            stalled.sendall(b"NR")
            b.start()
            stalled.settimeout(5)
            same(stalled.recv(1), b"", "no deadline on the incomplete handshake")
            same(early.flush(b"SUB local 1\r\n" + publish("local", b"still up")),
                 [Message("local", "1", body=b"still up")])
            unavailable(early, "$JS.API.STREAM.CREATE.CASE", enc(STREAM))
            self.assertFalse(list(self.root.rglob("raft.full")))
            c.start()
            converged(c, create=True, current=2, expected=0)
            same(listeners(a), original)
            put(early, 1, b"ready")
        for node in self.nodes:
            node.stop()

    def test_unchanged_stock_failover_explicit_opt_in(self):
        # The fixture, ordinary binary, default profile and scoring are unchanged.
        with patch.dict(os.environ, {OWNER: self.first.env[OWNER]}):
            result = failover(SERVER)
        self.assertTrue(result["leader_changed"])
        same(result["post_ack"], {"stream": "CASE", "seq": 2})

    def test_incumbent_cannot_ack_or_read_without_quorum(self):
        for node in self.nodes:
            node.start()
        name = converged(self.first, create=True, expected=0, current=2)
        leader = next(n for n in self.nodes if n.name == name)
        followers = [n for n in self.nodes if n is not leader]
        with leader.connect() as wire:
            put(wire, 1, b"committed")
            same(converged(leader, expected=1, current=2), name)
            try:
                for node in followers:
                    node.proc.send_signal(signal.SIGSTOP)
                # A recently elected incumbent can still name itself leader.
                # The local membership, cached readiness and all disks are intact.
                wire.sock.settimeout(2)
                with leader.connect() as sink:
                    same(sink.flush(b"SUB events.a core\r\n"), [])
                    # More requests than the ingress capacity in one write.
                    # The Raft check can be in flight, or the queue can be full.
                    inboxes = [f"_INBOX.burst.{i}" for i in range(64)]
                    wire.send(b"SUB _INBOX.burst.* burst\r\n" + b"".join(
                        publish("events.a", str(i).encode(), inbox)
                        for i, inbox in enumerate(inboxes)))
                    pending = set(inboxes)
                    for _ in inboxes:
                        reply = wire.event()
                        pending.remove(reply.subject)
                        body = json.loads(reply.body)
                        same(body["error"]["code"], 503)
                        same(body["error"]["err_code"], 10008)
                        self.assertFalse({"stream", "seq", "success"} & body.keys())
                    for i, inbox in enumerate(inboxes):
                        same(sink.event(), Message("events.a", "core", inbox, body=str(i).encode()))
                    same(wire.flush(b"UNSUB burst\r\n"), [])
                # No PubAck is requested on the first few publications. They
                # must not wait in the ingress queue for a future majority.
                same(wire.flush(publish("events.a", b"no later commit") * 6), [])
                unavailable(wire, "events.a", b"must not commit later")
                unavailable(wire, "$JS.API.STREAM.INFO.CASE")
                with leader.connect() as sink:
                    same(sink.flush(b"SUB events.a core\r\n"), [])
                    same(wire.flush(publish("events.b", b"no PubAck requested") * 3), [])
                    unavailable(wire, "events.a", b"known stream with Core interest")
                    same(sink.event().body, b"known stream with Core interest")
                same(wire.flush(b"SUB up 1\r\n" + publish("up", b"core")),
                     [Message("up", "1", body=b"core")])
                with leader.connect() as fresh:
                    self.assertFalse(fresh.info.get("jetstream"))
            finally:
                for node in followers:
                    node.proc.send_signal(signal.SIGCONT)
            converged(leader, expected=1, current=2)
            put(wire, 2, b"back")
        for node in self.nodes:
            node.stop()

    def test_live_handoff_failover_and_cold_original_disk(self):
        a, b, c = self.nodes
        ids = {a.name: a.start()["server_id"]}
        original = listeners(a)
        with a.connect() as early:
            same(early.flush(b"SUB early.remote old\r\n"), [])
            unavailable(early, "events.a", b"must not be queued")
            for member in [b, c]:
                ids[member.name] = member.start()["server_id"]
            same(len(set(ids.values())), 3)
            leader = converged(a, create=True, expected=0, current=2)
            same(listeners(a), original, "listener was replaced")
            same(early.flush(), [], "early socket closed or work leaked")
            with b.connect() as source:
                same(source.flush(publish("early.remote", b"kept")), [])
            same(early.event(), Message("early.remote", "old", body=b"kept"))
            put(early, 1, b"before")
        same(converged(c, expected=1, current=2), leader)
        old = next(n for n in self.nodes if n.name == leader)
        survivors = [n for n in self.nodes if n != old]
        old.proc.kill()
        same(old.proc.wait(timeout=3), -9)
        new = converged(survivors[0], expected=1, current=1)
        self.assertIn(new, [n.name for n in survivors])
        with survivors[1].connect() as wire:
            get(wire, {"seq": 1}, 1, "events.a", b"before")
            put(wire, 2, b"after")
        same(converged(survivors[0], expected=2, current=1), new)
        for member in survivors:
            member.stop()

        # The old leader cannot learn this from a live peer. A deleted or
        # copied store and a missing image are never initial deployments.
        data = old.root / "store"
        saved = old.root / "saved"
        identity = old.root / "store.r3.identity"
        for directory in [data, identity]:
            directory.rename(saved)
            shutil.copytree(saved, directory)
            old.validate(ok=False)
            old.reject()
            shutil.rmtree(directory)
            saved.rename(directory)
        image = data / "raft.full"
        image.rename(saved)
        old.validate(ok=False)
        old.reject()
        # A well-formed image from this very group is also foreign if the
        # voter differs. Only an actual backend open checks its contents.
        shutil.copy2(survivors[0].root / "store/raft.full", image)
        old.reject()
        image.unlink()
        saved.rename(image)
        old.validate()
        same(old.start()["server_id"], ids[leader])
        replay(old, b"before")
        with old.connect() as wire:
            self.assertFalse(wire.info.get("jetstream"))
            unavailable(wire, "$JS.API.STREAM.INFO.CASE")
            unavailable(wire, "events.a", b"isolated")
        for member in survivors:
            same(member.start()["server_id"], ids[member.name])
        converged(old, expected=2, current=2)
        with old.connect() as wire:
            get(wire, {"seq": 2}, 2, "events.a", b"after")
            put(wire, 3, b"rejoined")
        for member in self.nodes:
            converged(member, expected=3, current=2)
        for member in self.nodes:
            member.stop()
        self.assertFalse(list(self.root.rglob("jetstream-rust")))


if __name__ == "__main__":
    if sys.platform != "linux":
        sys.exit("blocked: real owner and broker tests require Linux")
    SERVER, PROVISION = [Path(p).resolve(strict=True) for p in sys.argv[1:3]]
    unittest.main(argv=[sys.argv[0], *sys.argv[3:]], verbosity=2)
