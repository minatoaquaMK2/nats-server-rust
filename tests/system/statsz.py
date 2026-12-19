#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read unmodified brokers at controlled client lifecycle boundaries, one STATSZ per step."""
import argparse
import asyncio
import contextlib
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

import nats

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "parity"))
from wire import LOCAL, Wire, ports, same
from extra import SYSTEM, TESTS

APPS = """system_account: SYS
accounts {
  SYS: { users: [{user: audit, password: fixture}] }
  A: { users: [{user: alpha, password: fixture}] }
  B: { users: [{user: beta, password: fixture}] }
}
server_name: reporting
"""
USERS = {"SYS": "audit", "A": "alpha", "B": "beta"}
FIELDS = ("connections", "active_accounts", "active_servers")
PING = "$SYS.REQ.SERVER.PING."


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


async def wait_for(predicate, label, timeout=7):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(label)
        await asyncio.sleep(0.005)


@contextlib.asynccontextmanager
async def process(server, out, config, env=None):
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory() as tmp, (out / "server.log").open("xb") as log:
        port, = ports(1)
        cfg = Path(tmp) / "lab.conf"
        cfg.write_text(config)
        argv = [str(server), "-a", LOCAL, "-p", str(port), "-c", cfg.name, "-D"]
        (out / "run.json").write_text(json.dumps(dict(
            argv=argv, config_sha256=digest(cfg), binary_sha256=digest(server),
            nats_py=version("nats-py"), kernel=list(os.uname()), uid=os.getuid())))
        with subprocess.Popen(argv, cwd=tmp, env=env, stdin=subprocess.DEVNULL,
                              stdout=log, stderr=subprocess.STDOUT) as proc:
            try:
                # Control startup separately from the stock readiness probe below.
                await wait_for(lambda: proc.poll() is not None or
                               b"Server is ready" in (out / "server.log").read_bytes(), "startup")
                same(proc.poll(), None, "server exited before test")
                yield port
                same(proc.poll(), None, "server exited under test")
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
                        raise
                (out / "server.rc").write_text(f"{proc.returncode}\n")
                same(proc.returncode, 0, "SIGTERM")


class Clients:
    def __init__(self, port, out):
        self.port = port
        self.out = out
        self.rows = {}
        self.official = {}
        self.pending = {}
        self.events = {}
        self.readings = []
        self.opened = 0
        self.sequence = 0

    def record(self, kind, **data):
        self.sequence += 1
        entry = dict(kind=kind, index=self.sequence, ns=time.monotonic_ns(), **data)
        with (self.out / "events.jsonl").open("a") as f:
            print(json.dumps(entry, sort_keys=True), file=f)

    async def start(self, apps):
        self.observer = await self.open("SYS", "observer")
        self.sid = self.observer._server_info["server_id"]
        if apps:
            for acc in ("A", "B"):
                self.events[acc] = await self.observer.subscribe(f"$SYS.ACCOUNT.{acc}.*")
            await self.observer.flush()

    async def advisory(self, cid, acc, action):
        if acc not in self.events:
            return
        async with asyncio.timeout(4):
            while True:
                msg = await self.events[acc].next_msg(timeout=4)
                if msg.subject.rsplit(".", 1)[-1] not in {"CONNECT", "DISCONNECT"}:
                    continue
                same(msg.subject, f"$SYS.ACCOUNT.{acc}.{action}")
                event = json.loads(msg.data)
                same(event["server"]["id"], self.sid)
                same((event["client"]["id"], event["client"]["acc"]), (cid, acc))
                self.record("advisory", cid=cid, account=acc, action=action)
                return

    async def open(self, acc, name):
        nc = await nats.connect(f"nats://{LOCAL}:{self.port}", user=USERS[acc], password="fixture",
                                name=name, allow_reconnect=False, connect_timeout=4)
        cid = nc.client_id
        assert cid and cid not in self.rows
        self.official[cid] = nc
        self.opened += 1
        await nc.flush()
        self.rows[cid] = (acc, name)
        self.record("connect", cid=cid, account=acc, name=name)
        await self.advisory(cid, acc, "CONNECT")
        return nc

    def preauth(self):
        # A normal NATS client may wait after INFO before sending CONNECT.
        sock = socket.create_connection((LOCAL, self.port), timeout=3)
        try:
            wire = Wire(sock)
        except BaseException:
            sock.close()
            raise
        cid = wire.info["client_id"]
        assert cid not in self.rows
        self.pending[cid] = wire
        self.opened += 1
        self.rows[cid] = ("$G", "")
        self.record("info", cid=cid, port=sock.getsockname()[1])
        return cid

    async def login(self, cid, acc, name):
        self.pending[cid].connect(user=USERS[acc], name=name, **{"pass": "fixture"})
        self.rows[cid] = (acc, name)
        self.record("connect", cid=cid, account=acc, name=name)
        await self.advisory(cid, acc, "CONNECT")

    async def close(self, cid):
        acc, _ = self.rows.pop(cid)
        if cid in self.official:
            client = self.official.pop(cid)
            same(client.stats["reconnects"], 0)
            await client.close()
        else:
            self.pending.pop(cid).sock.close()
        self.record("close", cid=cid)
        await self.advisory(cid, acc, "DISCONNECT")

    async def shutdown(self):
        for wire in self.pending.values():
            wire.sock.close()
        for nc in self.official.values():
            await nc.close()

    async def request(self, name, options, step):
        msg = await self.observer.request(PING + name, json.dumps(options).encode(), timeout=4)
        body = json.loads(msg.data)
        self.record(name, step=step, response=body)
        same(body["server"]["id"], self.sid)
        return body

    async def connz(self, step, wait=False):
        deadline = time.monotonic() + 3
        while True:
            data = (await self.request("CONNZ", {"auth": True}, step))["data"]
            rows = data["connections"]
            actual = {c["cid"]: (c.get("account", "$G"), c.get("name", "")) for c in rows}
            same(len(rows), len(actual), "unique CIDs")
            same(data["num_connections"], len(rows))
            if actual == self.rows or not wait or time.monotonic() >= deadline:
                same(actual, self.rows, f"all CONNZ rows at {step}")
                same(data["total"], len(rows), "no pagination")
                return
            # Only synchronize an explicit close. No statistics retry.
            await asyncio.sleep(0.005)

    async def read(self, step, expected):
        same(len(self.rows), expected[0], step)
        same(len({acc for acc, _ in self.rows.values()}), expected[1], step)
        data = (await self.request("STATSZ", {}, step))["statsz"]
        got = tuple(data[key] for key in FIELDS)
        same(got, expected, f"single STATSZ at {step}")
        same(data["total_connections"], self.opened, f"total registrations at {step}")
        self.readings.append([step, list(got), self.opened])
        await self.connz(step + "-after")

    async def step(self, label, expected, change=None):
        await self.connz(label + "-before")
        if change:
            await change()
        await self.read(label, expected)


async def system_only(c):
    await c.step("stable", (1, 1, 1))
    await c.connz("held-before")
    held = c.preauth()
    await c.read("held", (2, 2, 1))
    await c.step("login-same-account", (2, 1, 1), lambda: c.login(held, "SYS", "second"))
    await c.close(held)
    await c.connz("close-second", wait=True)
    await c.read("after-close", (1, 1, 1))
    await c.connz("two-pending-before")
    first, second = c.preauth(), c.preauth()
    await c.read("two-pending", (3, 2, 1))
    await c.close(first)
    await c.connz("close-one-pending", wait=True)
    await c.read("one-pending", (2, 2, 1))
    await c.close(second)
    await c.connz("close-last-pending", wait=True)
    await c.read("none-pending", (1, 1, 1))


async def applications(c):
    await c.step("just-observer", (1, 1, 1))
    await c.connz("add-A-before")
    alpha = await c.open("A", "one")
    await c.read("add-A", (2, 2, 1))
    await c.connz("add-A2-before")
    other = await c.open("A", "two")
    await c.read("add-A2", (3, 2, 1))
    await c.connz("add-B-before")
    beta = await c.open("B", "three")
    await c.read("add-B", (4, 3, 1))
    await c.step("one-A-left", (3, 3, 1), lambda: c.close(alpha.client_id))
    await c.step("last-A-gone", (2, 2, 1), lambda: c.close(other.client_id))
    await c.step("all-apps-closed", (1, 1, 1), lambda: c.close(beta.client_id))
    await c.connz("concurrent-before")
    peers = await asyncio.gather(c.open("A", "concurrent-A"), c.open("B", "concurrent-B"))
    await c.read("concurrent-open", (3, 3, 1))
    await c.step("concurrent-close", (1, 1, 1),
                 lambda: asyncio.gather(*(c.close(n.client_id) for n in peers)))


async def run(server, out):
    out.mkdir(mode=0o700)
    # Preserve the original readiness socket, CID barrier and strict
    # single-shot assertion before running the controlled cases separately.
    stock = TESTS["system.ping_statsz"](server)
    (out / "stock.json").write_text(json.dumps(stock, sort_keys=True) + "\n")
    print("system.ping_statsz", stock, flush=True)
    results = {}
    for label, config, test in [("system", SYSTEM, system_only), ("accounts", APPS, applications)]:
        folder = out / label
        async with process(server, folder, config) as port:
            clients = Clients(port, folder)
            try:
                await clients.start(config == APPS)
                await test(clients)
                same(list(clients.rows), [clients.observer.client_id])
                same(clients.observer.stats["reconnects"], 0)
                results[label] = clients.readings
                print(label, json.dumps(clients.readings), flush=True)
            finally:
                await clients.shutdown()
    (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    return results


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Use assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    asyncio.run(run(args.server.resolve(strict=True), args.out.resolve()))
