#!/usr/bin/env python3
"""Differential, ordinary MQTT 3.1.1 session scenarios on dedicated loopback servers."""
import argparse
import asyncio
from contextlib import asynccontextmanager
import hashlib
import importlib.metadata
import json
from pathlib import Path
import secrets
import shutil
import tempfile

import paho.mqtt.client as mqtt
from queue import Queue

from client_interop import HOST
from mqtt_interop import broker

WAIT = 8


def field(value):
    if isinstance(value, str):
        value = value.encode()
    return len(value).to_bytes(2, "big") + value


def length(n):
    result = bytearray()
    while n >= 128:
        result.append(n % 128 | 128)
        n //= 128
    result.append(n)
    return bytes(result)


def frame(kind, data=b""):
    return bytes([kind]) + length(len(data)) + data


def pid(n):
    return n.to_bytes(2, "big")


class Wire:
    def __init__(self, reader, writer):
        self.r, self.w = reader, writer

    async def send(self, kind, data=b""):
        self.w.write(frame(kind, data))
        await self.w.drain()

    async def receive(self, timeout=WAIT):
        async with asyncio.timeout(timeout):
            kind = (await self.r.readexactly(1))[0]
            size = 0
            for i in range(4):
                b = (await self.r.readexactly(1))[0]
                size |= (b & 127) << (7 * i)
                if b < 128:
                    return kind, await self.r.readexactly(size)
            raise AssertionError("invalid remaining length from server")

    async def expect(self, kind, data):
        actual = await self.receive()
        assert actual == (kind, data), (kind, data, actual)

    async def ping(self):
        await self.send(0xC0)
        await self.expect(0xD0, b"")

    async def quiet(self, seconds=0.25):
        try:
            unexpected = await self.receive(seconds)
        except TimeoutError:
            return
        raise AssertionError(f"unsolicited packet: {unexpected!r}")

    async def sub(self, name, qos, packet=1):
        await self.send(0x82, pid(packet) + field(name) + bytes([qos]))
        await self.expect(0x90, pid(packet) + bytes([qos]))

    async def unsub(self, name, packet=2):
        await self.send(0xA2, pid(packet) + field(name))
        await self.expect(0xB0, pid(packet))

    async def publish(self, name, data, qos, packet=7, release=True, retain=False):
        await self.send(0x30 | (qos << 1) | int(retain),
                        field(name) + (pid(packet) if qos else b"") + data)
        if qos:
            await self.expect(0x40 if qos == 1 else 0x50, pid(packet))
        if qos == 2 and release:
            await self.release(packet)

    async def release(self, ident):
        await self.send(0x62, pid(ident))
        await self.expect(0x70, pid(ident))

    async def message(self, name, payload, qos, *, ack=True, retain=False):
        k, data = await self.receive()
        assert k >> 4 == 3 and ((k >> 1) & 3) == qos, (k, qos, data[:90])
        assert bool(k & 1) == retain, "unexpected RETAIN flag"
        spec = field(name)
        assert data.startswith(spec)
        pkid = int.from_bytes(data[len(spec):len(spec)+2], "big") if qos else 0
        assert data[len(spec)+(2 if qos else 0):] == payload
        if ack and qos:
            await self.send(0x40 if qos == 1 else 0x50, pid(pkid))
            if qos == 2:
                await self.expect(0x62, pid(pkid))
                await self.send(0x70, pid(pkid))
        return pkid, bool(k & 8)

    async def close(self, *, abrupt=False):
        if not self.w.is_closing():
            if not abrupt:
                await self.send(0xE0)
                async with asyncio.timeout(WAIT):
                    if await self.r.read(1):
                        raise AssertionError("server sent a packet after DISCONNECT")
            self.w.close()
            await self.w.wait_closed()


@asynccontextmanager
async def connect(port, token, name, *, clean=False, present=False, abrupt=False):
    reader, writer = await asyncio.open_connection(HOST, port)
    peer = Wire(reader, writer)
    try:
        await peer.send(0x10, field("MQTT") + bytes([4, 0xC2 if clean else 0xC0]) +
                        b"\x00\x00" + field(name) + field("session") + field(token))
        await peer.expect(0x20, bytes([present, 0]))
        yield peer
    except BaseException:
        writer.close()
        await writer.wait_closed()
        raise
    else:
        await peer.close(abrupt=abrupt)


async def lifecycle(binary, path, token):
    async with broker(binary, path, token) as (_, port):
        async with connect(port, token, "lifecycle", abrupt=True) as conn:
            await conn.ping()
        async with connect(port, token, "lifecycle", present=True) as conn:
            await conn.ping()
        async with connect(port, token, "lifecycle", clean=True) as conn:
            await conn.ping()
        async with connect(port, token, "lifecycle") as conn:
            await conn.ping()
    return {"present": [False, True, False, False]}


async def offline(binary, path, token):
    async with broker(binary, path, token) as (_, port):
        queues = (("qos-one", "desk/one", 1), ("qos-two", "desk/two", 2),
                  ("qos-zero", "desk/zero", 0))
        for client, topic, qos in queues:
            async with connect(port, token, client) as conn:
                await conn.sub(topic, qos)
        async with connect(port, token, "source", clean=True) as pub:
            for _, topic, qos in queues:
                await pub.publish(topic, b"while disconnected", qos)
            await pub.ping()
        dup = []
        for client, topic, qos in queues:
            async with connect(port, token, client, present=True) as conn:
                if qos:
                    _, d = await conn.message(topic, b"while disconnected", qos)
                    dup.append(d)
                await conn.ping()
                await conn.quiet()
                async with connect(port, token, "source", clean=True) as pub:
                    await pub.publish(topic, b"while connected", qos)
                await conn.message(topic, b"while connected", qos)
                await conn.ping()
        return {"first_offline_delivery_DUP": dup, "offline_qos0": False, "online_all_qos": True}


async def outstanding(port, token, conn, topic, qos, release):
    await conn.sub(topic, qos)
    async with connect(port, token, "sender", clean=True) as pub:
        await pub.publish(topic, b"one in flight", qos)
    first, first_dup = await conn.message(topic, b"one in flight", qos, ack=False)
    if release:
        await conn.send(0x50, pid(first))
        await conn.expect(0x62, pid(first))
    await conn.ping()
    return first, first_dup


async def drain_outgoing(port, token, topic, qos, release, first, first_dup):
    async with connect(port, token, "sink", present=True) as conn:
        if release:
            await conn.expect(0x62, pid(first))
            await conn.send(0x70, pid(first))
            result = {"phase": "PUBREL", "packet_id_preserved": True}
        else:
            second, dup = await conn.message(topic, b"one in flight", qos)
            result = {"phase": "PUBLISH", "first_DUP": first_dup, "resumed_DUP": dup,
                      "packet_id_preserved": first == second}
        await conn.ping()
        await conn.quiet()
    async with connect(port, token, "sink", present=True) as conn:
        await conn.ping()
        await conn.quiet()
    return result


async def outgoing(binary, path, token, qos, release, restart=False):
    topic = "inflight/topic"
    params = {"ack_wait": "750ms"}
    async with broker(binary, path, token, **params) as (_, port):
        async with connect(port, token, "sink", abrupt=True) as conn:
            first, first_dup = await outstanding(port, token, conn, topic, qos, release)
        if not restart:
            return await drain_outgoing(port, token, topic, qos, release, first, first_dup)
    async with broker(binary, path, token, **params) as (_, port):
        return await drain_outgoing(port, token, topic, qos, release, first, first_dup)


async def incoming(binary, path, token, restart):
    topic = "source/staged"
    async with broker(binary, path, token) as (_, port):
        async with connect(port, token, "sink") as conn:
            await conn.sub(topic, 1)
            async with connect(port, token, "sender", abrupt=True) as pub:
                await pub.publish(topic, b"staged", 2, release=False)
            await conn.ping()
            await conn.quiet()
            if not restart:
                await finish_incoming(port, conn, token, topic)
    if restart:
        async with broker(binary, path, token) as (_, port):
            async with connect(port, token, "sink", present=True) as conn:
                await conn.ping()
                await finish_incoming(port, conn, token, topic)
    return {"PUBREL_delivered": 1, "duplicate_PUBREL_delivered": 0, "restart": restart}


async def finish_incoming(port, conn, token, topic):
    async with connect(port, token, "sender", present=True) as pub:
        await pub.release(7)
        await conn.message(topic, b"staged", 1)
        await pub.release(7)
        await conn.ping()
        await conn.quiet()


async def restart(binary, path, token, hard_stop=False):
    async with broker(binary, path, token, hard_stop=hard_stop) as (_, port):
        async with connect(port, token, "sink") as conn:
            await conn.sub("office/#", 2)
            await conn.sub("delete", 1)
            await conn.unsub("delete")
        async with connect(port, token, "pub", clean=True) as pub:
            await pub.publish("office/before", b"saved before restart", 1)
            await pub.publish("delete", b"ignored", 1)
    async with broker(binary, path, token) as (_, port):
        async with connect(port, token, "pub", clean=True) as pub:
            await pub.publish("office/after", b"saved after restart", 2)
            await pub.publish("delete", b"ignored", 1)
        async with connect(port, token, "sink", present=True) as conn:
            await conn.message("office/before", b"saved before restart", 1)
            await conn.message("office/after", b"saved after restart", 2)
            await conn.ping()
            await conn.quiet()
    return {"before_and_after": True, "unsub_preserved": True, "hard_stop": hard_stop}


async def overlapping(binary, path, token):
    async with broker(binary, path, token) as (_, port):
        async with connect(port, token, "sink") as conn:
            await conn.sub("overlap/#", 2)
            await conn.sub("overlap/+", 2)
        async with connect(port, token, "publisher", clean=True) as pub:
            await pub.publish("overlap/test", b"two filters", 2)
        async with connect(port, token, "sink", present=True) as conn:
            # Either matching subscription can deliver first. Record both
            # PUBLISHes before acknowledging either one.
            a, _ = await conn.message("overlap/test", b"two filters", 2, ack=False)
            b, _ = await conn.message("overlap/test", b"two filters", 2, ack=False)
            assert a != b, "overlapping filters require distinct in-flight packet IDs"
            for ident in (a, b):
                await conn.send(0x50, pid(ident))
                await conn.expect(0x62, pid(ident))
                await conn.send(0x70, pid(ident))
            await conn.ping()
            await conn.quiet()
    return {"independent_deliveries": 2, "distinct_packet_ids": True}


async def clean_reset(binary, path, token):
    async with broker(binary, path, token) as (_, port):
        async with connect(port, token, "sink") as conn:
            await conn.sub("removed/topic", 1)
        async with connect(port, token, "publisher", clean=True) as pub:
            await pub.publish("removed/topic", b"never delivered", 1)
        async with connect(port, token, "sink", clean=True) as conn:
            await conn.ping()
            await conn.quiet()
        async with connect(port, token, "sink") as conn:
            await conn.ping()
            await conn.quiet()
    return {"backlog_discarded": True, "session_present_after_clean": False}


async def paho_session(binary, path, token):
    async with broker(binary, path, token) as (_, port):
        flags, messages, subscribed = (Queue() for _ in range(3))
        peer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, "paho-session",
                           clean_session=False, protocol=mqtt.MQTTv311,
                           reconnect_on_failure=False)
        peer.username_pw_set("session", token)
        peer.on_connect = lambda c, u, f, r, p: flags.put((f.session_present, r.value))
        peer.on_subscribe = lambda c, u, i, r, p: subscribed.put([x.value for x in r])
        peer.on_message = lambda c, u, msg: messages.put((msg.topic, msg.payload, msg.qos))
        peer.connect(HOST, port)
        peer.loop_start()
        try:
            assert await asyncio.to_thread(flags.get, True, WAIT) == (False, 0)
            assert peer.subscribe("library/+/", 1)[0] == mqtt.MQTT_ERR_SUCCESS
            assert await asyncio.to_thread(subscribed.get, True, WAIT) == [1]
        finally:
            peer.disconnect()
            peer.loop_stop()
        async with connect(port, token, "native", clean=True) as pub:
            # The wire fixture above independently waits for disconnect EOF.
            await pub.publish("library/book/", b"offline using Paho", 1)
        peer.reconnect()
        peer.loop_start()
        try:
            assert await asyncio.to_thread(flags.get, True, WAIT) == (True, 0)
            assert await asyncio.to_thread(messages.get, True, WAIT) == (
                "library/book/", b"offline using Paho", 1)
            assert messages.empty()
        finally:
            peer.disconnect()
            peer.loop_stop()
    return {"paho": importlib.metadata.version("paho-mqtt"), "resumed": True}


CASES = {
    "lifecycle": lifecycle,
    "offline": offline,
    "outgoing_qos1": lambda *args: outgoing(*args, 1, False),
    "outgoing_qos2_publish": lambda *args: outgoing(*args, 2, False),
    "outgoing_qos2_pubrel": lambda *args: outgoing(*args, 2, True),
    "outgoing_qos1_restart": lambda *args: outgoing(*args, 1, False, True),
    "outgoing_qos2_pubrel_restart": lambda *args: outgoing(*args, 2, True, True),
    "incoming_qos2_reconnect": lambda *args: incoming(*args, False),
    "incoming_qos2_restart": lambda *args: incoming(*args, True),
    "offline_restart": restart,
    "offline_hard_stop": lambda *args: restart(*args, True),
    "overlapping_offline": overlapping,
    "clean_reset": clean_reset,
    "paho_nonclean": paho_session,
}


async def suite(exe, cases, label, expected):
    source = exe.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="nats-mqtt-candidate-") as staged:
        exe = Path(staged) / "nats-server"
        shutil.copy2(source, exe)
        sha256 = hashlib.sha256(exe.read_bytes()).hexdigest()
        if expected and expected != sha256:
            raise RuntimeError(f"{label} candidate SHA-256 changed: {sha256}")
        result = {"sha256": sha256, "cases": {}}
        for name in cases:
            with tempfile.TemporaryDirectory(prefix="nats-mqtt-session-") as tmp:
                try:
                    assert (report := await CASES[name](exe, Path(tmp), secrets.token_hex(20)))
                    result["cases"][name] = {"status": "PASS", "observed": report}
                    print(label, name, report, flush=True)
                except Exception as err:
                    result["cases"][name] = {"status": "FAIL", "reason": f"{type(err).__name__}: {err}"}
                    print(label, name, result["cases"][name], flush=True)
        return result


async def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--go", required=True, type=Path)
    cli.add_argument("--rust", type=Path)
    cli.add_argument("--expect-go-sha256")
    cli.add_argument("--expect-rust-sha256")
    cli.add_argument("--case", action="append", choices=CASES)
    cli.add_argument("--json", type=Path, required=True)
    args = cli.parse_args()
    cases = args.case or list(CASES)
    result = {"test_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              "broker_fixture_sha256": hashlib.sha256(Path(__file__).with_name(
                  "mqtt_interop.py").read_bytes()).hexdigest(),
              "go": await suite(args.go, cases, "go", args.expect_go_sha256)}
    good = all(c["status"] == "PASS" for c in result["go"]["cases"].values())
    if args.rust and good:
        result["rust"] = await suite(args.rust, cases, "rust", args.expect_rust_sha256)
        result["comparison"] = {name: "MATCH" if result["go"]["cases"][name] ==
                                result["rust"]["cases"][name] else "GAP" for name in cases}
        good &= set(result["comparison"].values()) == {"MATCH"}
    args.json.write_text(json.dumps(result, indent=2) + "\n")
    raise SystemExit(0 if good else 1)


if __name__ == "__main__":
    asyncio.run(main())
