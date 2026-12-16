#!/usr/bin/env python3
"""Functional checks against a local nats-server via Eclipse Paho and nats-py.

This tests clean MQTT 3.1.1 sessions only. Local temporary data is unique per
run. Pass --server /path/to/nats-server; requires client_interop.py and its
dependencies, plus paho-mqtt 2.1.
"""
import argparse
import asyncio
from contextlib import asynccontextmanager, contextmanager
import hashlib
import importlib.metadata
import json
from pathlib import Path
from queue import Queue
import secrets
import tempfile

import nats
import paho.mqtt.client as mqtt

from client_interop import HOST, PAYLOAD, certs, ports, subscription_barrier

WAIT = 7


@asynccontextmanager
async def broker(exe, directory, token, secure=False, ack_wait=None, hard_stop=False):
    tcp, port = ports()
    config = [f'listen: "{HOST}:{tcp}"', 'server_name: "mqtt-interop"',
              'jetstream { store_dir: "store" }', f'authorization {{ token: "{token}" }}']
    tls = (', tls { cert_file:"server.crt", key_file:"server.key", '
           'ca_file:"ca.crt", verify:true }') if secure else ''
    timer = f', ack_wait: "{ack_wait}"' if ack_wait else ''
    config.append(f'mqtt {{ listen: "{HOST}:{port}"{tls}{timer} }}')
    (directory / "mqtt.conf").write_text("\n".join(config) + "\n")
    proc = await asyncio.create_subprocess_exec(
        exe, "-c", "mqtt.conf", cwd=directory, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT)
    try:
        log = []
        async with asyncio.timeout(12):
            while line := await proc.stdout.readline():
                log.append(line.decode(errors="replace").replace(token, "<redacted>"))
                if b"Server is ready" in line:
                    break
            else:
                raise RuntimeError("startup failed: " + "".join(log)[-750:])
        yield tcp, port
    finally:
        if proc.returncode is None:
            (proc.kill if hard_stop else proc.terminate)()
            try:
                await asyncio.wait_for(proc.wait(), 5)
            except TimeoutError:
                proc.kill()
                await proc.wait()


class Peer:
    def __init__(self, name, token, tls):
        self.connack, self.suback, self.messages, self.unsuback = (Queue() for _ in range(4))
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name,
                                  clean_session=True, protocol=mqtt.MQTTv311,
                                  reconnect_on_failure=False)
        self.client.username_pw_set("mqtt", token)
        if tls:
            self.client.tls_set(ca_certs=str(tls / "ca.crt"),
                                certfile=str(tls / "client.crt"), keyfile=str(tls / "client.key"))
        self.client.on_connect = lambda c, u, f, r, p: self.connack.put((f.session_present, r.value))
        self.client.on_subscribe = lambda c, u, i, r, p: self.suback.put((i, [x.value for x in r]))
        self.client.on_unsubscribe = lambda c, u, i, r, p: self.unsuback.put(i)
        self.client.on_message = lambda c, u, msg: self.messages.put(
            (msg.topic, msg.payload, msg.qos, msg.retain))

    def subscribe(self, topic, qos):
        status, ident = self.client.subscribe(topic, qos)
        assert status == mqtt.MQTT_ERR_SUCCESS
        assert self.suback.get(timeout=WAIT) == (ident, [qos])

    def unsubscribe(self, topic):
        status, ident = self.client.unsubscribe(topic)
        assert status == mqtt.MQTT_ERR_SUCCESS
        assert self.unsuback.get(timeout=WAIT) == ident

    def send(self, topic, data, qos, retain=False):
        item = self.client.publish(topic, data, qos, retain)
        item.wait_for_publish(timeout=WAIT)
        assert item.is_published(), (topic, "publish did not complete", qos)

    def receive(self, topic, data, qos, retain=False):
        got = self.messages.get(timeout=WAIT)
        assert got == (topic, data, qos, retain), (
            got[0], len(got[1]), got[2:], topic, len(data), qos, retain)


@contextmanager
def peer(name, token, port, tls=None):
    p = Peer(name, token, tls)
    p.client.connect(HOST, port, keepalive=30)
    p.client.loop_start()
    try:
        assert p.connack.get(timeout=WAIT) == (False, 0)
        yield p
    finally:
        p.client.disconnect()
        p.client.loop_stop()


async def exercise(binary, directory, report):
    token = secrets.token_hex(20)

    def passed(test):
        report["results"][test] = "PASS"
        print(test, "PASS", flush=True)

    async with broker(binary, directory, token) as (tcp, port):
        native = await nats.connect(f"nats://{HOST}:{tcp}", token=token,
                                    allow_reconnect=False, connect_timeout=3)
        try:
            sub = await native.subscribe("lab.*.data")
            await subscription_barrier(native)
            with peer("source", token, port) as pub, peer("sink", token, port) as target:
                target.subscribe("lab/+/data", 2)
                for qos in (0, 1, 2):
                    topic = f"lab/{qos}/data"
                    pub.send(topic, PAYLOAD, qos)
                    target.receive(topic, PAYLOAD, qos)
                    message = await sub.next_msg(timeout=WAIT)
                    assert message.subject == f"lab.{qos}.data" and message.data == PAYLOAD
                    assert message.headers["Nmqtt-Pub"].startswith(str(qos))
                    passed(f"mqtt_to_mqtt_and_nats_qos{qos}")
                await native.publish("lab.native.data", PAYLOAD[::-1])
                await native.flush(timeout=WAIT)
                await asyncio.to_thread(target.receive, "lab/native/data", PAYLOAD[::-1], 0)
                passed("nats_to_mqtt")
                target.subscribe("site/#", 1)
                for topic in ("site", "site/room.1/temp", "site//end"):
                    pub.send(topic, b"reading", 1)
                    target.receive(topic, b"reading", 1)
                passed("parent_wildcard_literal_dot_and_empty_level")
                target.unsubscribe("site/#")
                pub.send("site/quiet", b"unsubscribed", 1)
                pub.send("lab/again/data", b"marker", 1)
                target.receive("lab/again/data", b"marker", 1)
                passed("unsubscribe_barrier")
                pub.send("cache/key", b"first", 1, retain=True)
                pub.send("cache/key", b"latest", 2, retain=True)
            with peer("replay", token, port) as replay:
                replay.subscribe("cache/#", 2)
                replay.receive("cache/key", b"latest", 2, retain=True)
                passed("retained_replace_and_replay")
        finally:
            await native.close()
    async with broker(binary, directory, token) as (_, port):
        with peer("restart", token, port) as replay:
            replay.subscribe("cache/key", 2)
            replay.receive("cache/key", b"latest", 2, retain=True)
            passed("retained_restart")
            replay.send("cache/key", b"", 1, retain=True)
            replay.receive("cache/key", b"", 1, retain=False)
    async with broker(binary, directory, token, secure=True) as (_, port):
        with peer("secure", token, port, directory) as replay:
            replay.subscribe("cache/#", 2)
            replay.send("cache/secure", b"verified", 1)
            replay.receive("cache/secure", b"verified", 1)
            passed("retained_delete_restart_and_mqtt_mtls")


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args()
    binary = args.server.resolve(strict=True)
    report = {
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "nats-py": importlib.metadata.version("nats-py"),
        "paho-mqtt": importlib.metadata.version("paho-mqtt"),
        "payload_bytes_each_way": len(PAYLOAD),
        "results": {},
    }
    with tempfile.TemporaryDirectory(prefix="nats-mqtt-client-") as tmp:
        directory = Path(tmp)
        certs(directory)
        await exercise(binary, directory, report)
    if args.json:
        args.json.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
