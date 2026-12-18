# SPDX-License-Identifier: Apache-2.0
"""Pinned Rust-only, unpooled R3 via broker route sockets, not cross-Go Raft.

Run with the opt-in nats-r3-local binary. Reuse the exact durable fixture
including independent cold-replay proof and the original client connection.
"""
import asyncio
from importlib.metadata import version
import json
from pathlib import Path
import subprocess
import sys
import tempfile

import nats
from nats.errors import TimeoutError as NatsTimeout

from launch_durable_cli import check, config, event, probe, ready


async def greeting(addr, proc):
    for _ in range(150):
        check(proc.poll() is None, "server stopped before INFO")
        try:
            reader, writer = await asyncio.open_connection(*addr.split(":"))
            try:
                line = await asyncio.wait_for(reader.readline(), 2)
                check(line.startswith(b"INFO "), "expected NATS protocol on listener")
                return json.loads(line[5:])
            finally:
                writer.close()
                await writer.wait_closed()
        except OSError:
            await asyncio.sleep(0.04)
    raise RuntimeError("listener not ready")


async def core(procs, ports, token, pins):
    # The declared route endpoint must really speak NATS and the same
    # persistent server ID must be visible at the ordinary client endpoint.
    for pin in pins["members"]:
        name = pin["name"]
        public = await greeting(ports[name], procs[name])
        route = await greeting(pin["listen"], procs[name])
        for info in [public, route]:
            check(info["server_id"] == pin["key"] and info["server_name"] == name
                  and info["cluster"] == pins["cluster"], "route/client identity")
        check(public["auth_required"] and public["jetstream"], "bad client capabilities")
        check(route["proto"] == 2 and route["headers"], "bad NATS route capabilities")
    event("broker_route_identity", members=len(pins["members"]), protocol=2)
    conns = {}
    try:
        for name in ports:
            conns[name] = await nats.connect(
                "nats://" + ports[name], token=token, allow_reconnect=False, dont_randomize=True
            )
        pairs = [("Mallard", "Pipit"), ("Pipit", "Wren"), ("Wren", "Mallard")]
        for origin, target in pairs:
            subject = f"core.{origin}.{target}"
            sub = await conns[target].subscribe(subject)
            await conns[target].flush()
            for _ in range(70):
                await conns[origin].publish(subject, b"warm")
                await conns[origin].flush()
                try:
                    msg = await sub.next_msg(timeout=0.1)
                    check(msg.data == b"warm", "wrong warmup")
                    break
                except NatsTimeout:
                    continue
            else:
                raise RuntimeError("no Core route")
            payload = b"tcp\x00\xff"
            await conns[origin].publish(subject, payload, headers={"X-Link": origin})
            await conns[origin].flush()
            while True:
                msg = await sub.next_msg(timeout=2)
                if msg.data != b"warm":
                    break
            check(msg.data == payload and msg.headers == {"X-Link": origin}, "Core wire data")
            await sub.unsubscribe()
            event("core_route", via=origin, target=target, binary=True)
    finally:
        for conn in conns.values():
            await conn.close()


async def exactly_once(procs, ports, token, clients, pins):
    for pin in pins["members"]:
        name = pin["name"]
        await greeting(ports[name], procs[name])
        clients[name] = await nats.connect(
            "nats://" + ports[name], token=token, allow_reconnect=False, dont_randomize=True
        )
    # No message ID: deduplication must not mask accidental second ingress from
    # a remote Core subscription. Three different local interests, one append.
    subscriptions = {}
    for n, client in clients.items():
        subscriptions[n] = await client.subscribe("events.*")
        await client.flush()
    js = clients["Pipit"].jetstream(timeout=5)
    await ready(lambda: js.add_stream(name="R", subjects=["events.*"],
                                      storage="file", num_replicas=3))
    # Local flush alone is not a cross-peer interest barrier. Install a
    # second, later subject on the same ordered route, wait for a byte to
    # reach each intended subscriber from each publisher, then count. The
    # barrier sorts after events.* in both fresh subscription snapshots.
    for target, client in clients.items():
        for via in ["Mallard", "Wren"]:
            if via == target:
                continue
            barrier = f"zsync.{target}.{via}"
            ready_sub = await client.subscribe(barrier)
            await client.flush()
            for _ in range(60):
                await clients[via].publish(barrier, b"linked")
                await clients[via].flush()
                try:
                    reached = await ready_sub.next_msg(timeout=0.1)
                except NatsTimeout:
                    continue
                check(reached.data == b"linked", "incorrect interest barrier")
                break
            else:
                raise RuntimeError("peer interest did not propagate")
            await ready_sub.unsubscribe()
    for index, via in enumerate(["Mallard", "Wren"], start=1):
        payload = b"core-and-replica" + bytes([0, index])
        ack = await clients[via].jetstream(timeout=5).publish("events.one", payload)
        check(not ack.duplicate and ack.seq == index, "unrelated local replay")
        for n, sub in subscriptions.items():
            m = await sub.next_msg(timeout=2)
            check(m.data == payload and m.subject == "events.one", "lost or duplicate Core delivery")
        for n, client in clients.items():
            info = await client.jetstream(timeout=5).stream_info("R")
            check(info.state.messages == info.state.last_seq == index, "duplicate stream append")
            check(subscriptions[n].pending_msgs == 0, "duplicate Core delivery")
    event("one_append_per_publish", publishers=2, subscribers=3, core_messages=6,
          stream_messages=2, dedup_header=False)


def routed_config(root, binary):
    commands, ports, token = config(root, binary)
    for name, cmd in commands.items():
        cmd.append("--routed")
        path = root / (name + ".conf")
        text = path.read_text().replace("nats://", "nats-route://")
        path.write_text(text.replace("cluster {\n", "cluster {\n pool_size: -1\n "
                                     "no_advertise: true\n compression: off\n"))
    return commands, ports, token


async def run(binary, verify_counts):
    check(version("nats-py") == "2.17.0", "expected released nats-py 2.17.0")
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        commands, ports, token = routed_config(root, binary)
        pins = json.loads((root / "pins.json").read_text())
        procs, clients = {}, {}
        try:
            for name, cmd in reversed(commands.items()):
                procs[name] = subprocess.Popen(cmd, cwd=root, stdin=subprocess.DEVNULL)
            if verify_counts:
                await exactly_once(procs, ports, token, clients, pins)
            else:
                await core(procs, ports, token, pins)
                await probe(procs, ports, token, clients, root, commands)
            check(not any(root.glob("*.js/jetstream-rust")), "unexpected standalone store")
            event("single_backend", local_engine=False)
        finally:
            for c in clients.values():
                await c.close()
            for p in procs.values():
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=5)


async def main(binary):
    await run(binary, True)
    await run(binary, False)


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(Path(sys.argv[1]).resolve(strict=True)), timeout=90))
