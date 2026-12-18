#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the ordinary Linux broker with only a config file and a fresh home."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import contextlib
from importlib.metadata import version
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
import socket
import sys
import tempfile
import unittest

import verify_staged as staged
from verify_staged import LOCAL, OWNER, Node, ports, same


def trace_validation(node, label, output):
    """Trace from exec, even if all listeners are occupied."""
    before = staged.snapshot(node.root.parent)
    log = output / (label + ".strace")
    calls = "%file,bind,listen,connect,fsync,fdatasync,ftruncate,fchmod,fchown"
    result = subprocess.run(["strace", "-f", "-qq", "-o", log, "-e", f"trace={calls}",
                             *node.cmd, "-t"], cwd=node.root, env=node.env,
                            capture_output=True, timeout=15)
    same(result.returncode, 0, result.stderr[-500:])
    same(staged.snapshot(node.root.parent), before, "validation changed files")
    lines = log.read_text().splitlines()
    if not any("parity.conf" in line for line in lines):
        raise AssertionError("trace did not inspect this node's config")
    if label == "existing" and not all(any(name in line for line in lines)
                                       for name in ["owner-v1.catalog", "identity-v1.local", "raft.full"]):
        raise AssertionError("trace did not validate the original identity and image")
    mutations = re.compile(
        r"\b(?:creat|rename\w*|link\w*|symlink\w*|unlink\w*|mkdir\w*|rmdir|mknod\w*|bind|connect|"
        r"listen|truncate|ftruncate|fsync|fdatasync|f?chmod\w*|f?chown\w*|[fl]?(?:set|remove)xattr)"
        r"\(|O_(?:WRONLY|RDWR|CREAT|TRUNC|TMPFILE)"
    )
    same([line for line in lines if mutations.search(line)], [], f"side effects during {label} -t")
    print(f"{label} -t traced, no mutation, bind, listen or connect", flush=True)


class Ordinary(unittest.TestCase):
    trace_dir = None

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.home = self.root / "home"
        self.home.mkdir(mode=0o700)
        selected = ports(6)
        self.nodes = []
        for index in range(3):
            node = Node(self.root, selected[index], selected[3:], index)
            self.addCleanup(node.close)
            node.config.write_text(f'host: "{LOCAL}"\nport: {node.client}\n' + node.config.read_text())
            node.cmd = [staged.SERVER, "-c", node.config]
            node.env = {"HOME": str(self.home), "PATH": os.defpath}
            self.assertNotIn(OWNER, node.env)
            self.nodes.append(node)
        self.first = self.nodes[0]

    def test_ordinary_config_read_only_before_first_claim(self):
        with socket.socket() as client, socket.socket() as route:
            client.bind((LOCAL, self.first.client))
            route.bind((LOCAL, self.first.route))
            client.listen()
            route.listen()
            self.first.validate()
            if self.trace_dir:
                trace_validation(self.first, "fresh", self.trace_dir)
            self.first.reject()
        same(list(self.home.iterdir()), [])
        same(list(self.first.root.iterdir()), [self.first.config])

    test_first_core_before_peers = staged.Waiting.test_first_core_before_peers
    test_no_jetstream_while_waiting = staged.Waiting.test_no_jetstream_while_waiting
    test_sigterm_interrupts_enrollment_and_releases_both_ports = (
        staged.Waiting.test_sigterm_interrupts_enrollment_and_releases_both_ports
    )

    test_incumbent_cannot_ack_or_read_without_quorum = (
        staged.Cluster.test_incumbent_cannot_ack_or_read_without_quorum
    )
    test_stalled_enrollment_expires_without_replacing_core = (
        staged.Cluster.test_stalled_enrollment_expires_without_replacing_core
    )

    def test_incomplete_pins_and_unsafe_owners_never_select_another_profile(self):
        a = self.first
        for suffix in [".r3.json", ".r3.seed", ".r3.seed.used"]:
            pin = Path(str(a.config) + suffix)
            pin.write_bytes(b"incomplete")
            a.validate(ok=False)
            a.reject()
            pin.unlink()
        clean = a.env
        for env in [{"PATH": os.defpath}, {"HOME": ""}, {"HOME": "../home"},
                    {"HOME": str(self.root / "unknown")},
                    {**clean, OWNER: ""}, {**clean, OWNER: str(self.root / "uninstalled")}]:
            a.env = env
            a.validate(ok=False)
            a.reject()
        a.env = clean
        for option in ["--name=A", "--addr=0.0.0.0"]:
            a.validate(option, ok=False)
        a.validate("--test_reload", a.config, ok=False)
        same(list(self.home.iterdir()), [])

    def test_concurrent_installation_and_missing_owner_history(self):
        with ThreadPoolExecutor(max_workers=3) as pool:
            info = list(pool.map(lambda n: n.start(), self.nodes))
        same(len({view["server_id"] for view in info}), 3)
        staged.converged(self.first, create=True, current=2, expected=0)
        for node in self.nodes:
            node.stop()
            same(set(node.root.iterdir()), {node.root / "store", node.config})
        saved = self.root / "saved"
        data = self.first.root / "store"
        for directory in [self.home / ".nats-r3", data, data / ".nats-r3"]:
            directory.rename(saved)
            self.first.validate(ok=False)
            self.first.reject()
            shutil.copytree(saved, directory)
            self.first.validate(ok=False)
            self.first.reject()
            shutil.rmtree(directory)
            saved.rename(directory)
        for file in [self.home / ".nats-r3.install", self.home / ".nats-r3/owner-v1.catalog",
                     data / ".nats-r3/identity-v1.local", data / "raft.full"]:
            file.rename(saved)
            self.first.validate(ok=False)
            self.first.reject()
            file.write_bytes(b"broken")
            file.chmod(0o600)
            self.first.validate(ok=False)
            self.first.reject()
            file.unlink()
            saved.rename(file)
        image = data / "raft.full"
        image.rename(saved)
        shutil.copy2(self.nodes[1].root / "store/raft.full", image)
        self.first.validate(ok=False)
        self.first.reject()
        image.unlink()
        saved.rename(image)
        self.first.validate()
        same(self.first.start()["server_id"], info[0]["server_id"])
        self.first.stop()

    def test_surviving_follower_connection_and_original_disk(self):
        asyncio.run(asyncio.wait_for(self.failover_and_replay(), timeout=75))

    async def failover_and_replay(self):
        import nats
        from nats.js.errors import ServiceUnavailableError

        same(version("nats-py"), "2.17.0")
        ids = {n.name: n.start()["server_id"] for n in self.nodes}
        leader = staged.converged(self.first, create=True, current=2, expected=0)
        old = next(n for n in self.nodes if n.name == leader)
        survivors = [n for n in self.nodes if n != old]

        async def connect(node):
            client = await nats.connect(f"nats://{LOCAL}:{node.client}", allow_reconnect=False,
                                        dont_randomize=True, connect_timeout=3)
            self.assertIsNotNone(client.client_id)
            same(client.connected_url.port, node.client)
            return client

        async def read(js, seq, data):
            msg = await js.get_msg("CASE", seq=seq)
            same((msg.seq, msg.subject, msg.data), (seq, "events.a", data))

        async def write(js, seq, data):
            ack = await js.publish("events.a", data)
            same((ack.stream, ack.seq), ("CASE", seq))

        async with contextlib.AsyncExitStack() as close:
            # Keep BOTH followers connected before the kill. Whichever one
            # loses the election must still forward on that original socket.
            clients = {}
            for node in survivors:
                client = await connect(node)
                close.push_async_callback(client.close)
                clients[node] = (client, client.client_id, client.jetstream(timeout=4))
            await write(clients[survivors[0]][2], 1, b"before")
            same(staged.converged(old, expected=1, current=2), leader)
            for _, _, js in clients.values():
                await read(js, 1, b"before")
            old.proc.kill()
            same(old.proc.wait(timeout=4), -9)
            new = await asyncio.to_thread(staged.converged, survivors[0], expected=1, current=1)
            self.assertIn(new, [n.name for n in survivors])
            follower = next(n for n in survivors if n.name != new)
            client, original, js = clients[follower]
            same((await js.stream_info("CASE")).cluster.leader, new)
            await read(js, 1, b"before")
            await write(js, 2, b"after")
            await read(js, 2, b"after")
            same((await js.stream_info("CASE")).cluster.leader, new)
            same((client.connected_url.port, client.client_id, client.stats["reconnects"]),
                 (follower.client, original, 0))
            same(staged.converged(follower, expected=2, current=1), new)
            print(f"nats-py 2.17.0 {leader}->{new} follower={follower.name} port={follower.client} "
                  f"client_id={original} reconnects=0 seq=1,2 data=before,after", flush=True)

        for member in survivors:
            member.stop()
        old.validate()
        if self.trace_dir:
            trace_validation(old, "existing", self.trace_dir)
        same(old.start()["server_id"], ids[leader])
        # Assert replay and the payload digest while no peer can supply them.
        staged.replay(old, b"before")
        record = next(json.loads(line) for line in os.pread(old.log.fileno(), 262144, 0).splitlines()
                      if line.startswith(b"{") and b"pre_network_replay" in line
                      and json.loads(line)["pid"] == old.proc.pid)
        print("isolated original", json.dumps(record, sort_keys=True), flush=True)
        client = await connect(old)
        try:
            js = client.jetstream(timeout=4)
            for operation in [lambda: js.stream_info("CASE"), lambda: js.get_msg("CASE", seq=1),
                              lambda: js.publish("events.a", b"isolated")]:
                with self.assertRaises(ServiceUnavailableError) as failure:
                    await operation()
                same((failure.exception.code, failure.exception.err_code), (503, 10008))
            for node in survivors:
                same(node.start()["server_id"], ids[node.name])
            await asyncio.to_thread(staged.converged, old, expected=2, current=2)
            await read(js, 1, b"before")
            await read(js, 2, b"after")
            await write(js, 3, b"rejoined")
            await read(js, 3, b"rejoined")
            same(client.stats["reconnects"], 0)
            print("isolated INFO/GET/PUB 503/10008; originals rejoined seq=3 reconnects=0", flush=True)
        finally:
            await client.close()
        for member in self.nodes:
            staged.converged(member, expected=3, current=2)
        for member in self.nodes:
            member.stop()
        self.assertFalse(list(self.root.rglob("jetstream-rust")))
        self.assertFalse(list(self.root.rglob("*.r3.identity")))


if __name__ == "__main__":
    if sys.platform != "linux":
        print("blocked: ordinary local enrollment requires Linux", file=sys.stderr)
        sys.exit(77)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("--trace-dir", type=Path, help="save and verify fresh and recovery -t syscalls")
    args, tests = parser.parse_known_args()
    staged.SERVER = args.server.resolve(strict=True)
    if args.trace_dir:
        if not shutil.which("strace"):
            print("blocked: requested tracing requires strace", file=sys.stderr)
            sys.exit(77)
        Ordinary.trace_dir = args.trace_dir.resolve()
        Ordinary.trace_dir.mkdir()
    unittest.main(argv=[sys.argv[0], *tests], verbosity=2)
