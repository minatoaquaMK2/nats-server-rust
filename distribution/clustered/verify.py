#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Bounded distribution smoke, NOT the ordinary no-provisioning parity fixture.

Usage: python3 verify.py <distributed nats-server> <test-only nats-r3-local key generator>
"""
import asyncio
import fcntl
import hashlib
import os
import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from importlib.metadata import version

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "experiments/openraft/tests"))
from launch_durable_cli import check, event, probe
from launch_routed_cli import core, exactly_once, routed_config


def checksums(root):
    return sorted((str(p.relative_to(root)), hashlib.sha256(p.read_bytes()).hexdigest()
                   if p.is_file() else None) for p in root.rglob("*"))


def validate(cmd, root, success, marker=None):
    before = checksums(root)
    child = subprocess.run(cmd, cwd=root, capture_output=True, timeout=5)
    check(child.returncode == (0 if success else 1), f"unexpected preflight result: {child.returncode}")
    if marker is not None:
        check(marker in child.stdout + child.stderr, "unexpected CLI diagnostic")
    check(checksums(root) == before, "preflight changed files")


async def run(server, keygen, count_only, graceful):
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        # Disposable offline key generation only; none of the three running
        # servers receives a lab flag or uses the key generator as a runtime.
        _, ports, token = routed_config(root, keygen)
        commands = {}
        pins = json.loads((root / "pins.json").read_text())
        validate([server, "--version"], root, True, b"nats-server: v")
        validate([server, "--help"], root, True)
        for name in ports:
            cfg = root / f"{name}.conf"
            seed = root / f"{name}.conf.r3.seed"
            manifest = root / f"{name}.conf.r3.json"
            cmd = [server, "-c", cfg]
            validate([*cmd, "-t"], root, False)
            (root / f"{name}.seed").rename(seed)
            manifest.write_text(json.dumps(pins))
            manifest.chmod(0o600)
            validate([*cmd, "-t"], root, False)  # reject old native-v1 manifest
            native_pins = {k: v for k, v in pins.items() if k != "stream"}
            native_pins["version"] = 1
            manifest.write_text(json.dumps(native_pins))
            validate([*cmd, "-t"], root, False, b"manifest version 2")
            native_pins["version"] = 2
            manifest.write_text(json.dumps(native_pins))
            validate([*cmd, "-t"], root, True, b"is valid")
            validate([*cmd, "-t", "-n", "DifferentIdentity"], root, False)
            validate([*cmd, "-t", "-a", "0.0.0.0"], root, False)
            validate([*cmd, "-t", "--test_reload", cfg], root, False, b"requires restart")
            # Competing ownership must not consume this fresh identity.
            fd = os.open(root / f"{name}.js", os.O_RDONLY)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                validate([*cmd, "-t"], root, True, b"is valid")
                validate(cmd, root, False)
            finally:
                os.close(fd)
            commands[name] = cmd
        event("cli_preflight", command="nats-server -c", read_only=True,
              lock_collision_preserved_identity=True,
              identity="separate deployment pins; explicit token and no_advertise")
        procs, clients = {}, {}
        try:
            for name, cmd in reversed(commands.items()):
                procs[name] = subprocess.Popen(cmd, cwd=root, stdin=subprocess.DEVNULL)
            if count_only:
                await exactly_once(procs, ports, token, clients, pins)
            else:
                await core(procs, ports, token, pins)
                await probe(procs, ports, token, clients, root, commands,
                            same_restart=True, graceful=graceful, catalog=True)
            check(not any(root.glob("*.js/jetstream-rust")), "standalone store fallback")
            for client in clients.values():
                await client.close()
            for p in procs.values():
                if p.poll() is None:
                    p.send_signal(signal.SIGTERM)
                    check(p.wait(timeout=10) == 0, "ordinary SIGTERM exit")
            event("cli_shutdown", normal=True, undesired_standalone=False)
        finally:
            for client in clients.values():
                await client.close()
            for p in procs.values():
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=5)


async def main():
    check(version("nats-py") == "2.17.0", "expected released nats-py")
    server, keygen = [Path(a).resolve(strict=True) for a in sys.argv[1:]]
    check(not server.samefile(keygen), "servers must not use experimental launcher")
    event("binary", sha256=hashlib.sha256(server.read_bytes()).hexdigest(), client=version("nats-py"))
    await run(server, keygen, True, False)
    await run(server, keygen, False, False)
    await run(server, keygen, False, True)


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), timeout=150))
