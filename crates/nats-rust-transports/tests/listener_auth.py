#!/usr/bin/env python3
"""Accepted/rejected ordinary listener authentication against pinned local binaries."""
import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from queue import Queue
import shutil
import socket
import ssl
import tempfile
import time

import aiohttp
import nats
import paho.mqtt.client as paho
from client_interop import HOST, certs, subscription_barrier
from persistent_interop import connect as mqtt_wire


@dataclass(frozen=True)
class Login:
    user: str = ""
    password: str = ""
    token: str = ""

    def native(self):
        if self.token:
            return {"auth_token": self.token}
        return {"user": self.user, "pass": self.password} if self.user else {}

    def python(self):
        if self.token:
            return {"token": self.token}
        return {"user": self.user, "password": self.password} if self.user else {}


GLOBAL = Login(token="fixture-native-token")
TCP = Login("tcp", "fixture-tcp-password")
WS = Login("web", "fixture-web-password")
MQTT = Login("mqtt", "fixture-mqtt-password")
MQTT_TOKEN = Login(token="fixture-mqtt-token")
NONE = Login()
WRONG = Login("web", "different-password")
GLOBAL_TOKEN = 'authorization { token: "fixture-native-token" }'
GLOBAL_USER = 'authorization { user: "tcp", password: "fixture-tcp-password" }'
GLOBAL_USERS = '''
authorization {
  users [
    {user:"tcp", pass:"fixture-tcp-password", allowed_connection_types:["STANDARD"]},
    {user:"web", pass:"fixture-web-password", connection_types:["WEBSOCKET"]},
    {user:"mqtt", pass:"fixture-mqtt-password", clients:["MQTT"]},
    {user:"guest", pass:"fixture-guest-password", clients:["WEBSOCKET","MQTT"]}
  ]
}
'''
WS_OVERRIDE = 'authentication { username: "web", pass: "fixture-web-password" }'
MQTT_OVERRIDE = 'authorization { token: "fixture-mqtt-token" }'


def ports():
    with socket.socket() as a, socket.socket() as b, socket.socket() as c:
        for s in (a, b, c):
            s.bind((HOST, 0))
        return tuple(s.getsockname()[1] for s in (a, b, c))


def make_config(tcp, ws, mqtt, global_auth, ws_auth, mqtt_auth, secure=False):
    tls = ('tls { cert_file:"server.crt", key_file:"server.key", '
           'ca_file:"ca.crt", verify:true }')
    return f"""
    listen: "{HOST}:{tcp}"
    server_name: "listener-auth-fixture"
    jetstream {{ store_dir:"sessions" }}
    {global_auth}
    websocket {{ listen: "{HOST}:{ws}", {tls if secure else 'no_tls:true'}, {ws_auth} }}
    mqtt {{ listen: "{HOST}:{mqtt}", {tls + ',' if secure else ''} {mqtt_auth} }}
    """


@asynccontextmanager
async def broker(exe, path, global_auth="", ws_auth="", mqtt_auth="", secure=False):
    address = ports()
    (path / "nats.conf").write_text(make_config(*address, global_auth, ws_auth, mqtt_auth, secure))
    p = await asyncio.create_subprocess_exec(exe, "-c", "nats.conf", cwd=path,
                                             stdout=asyncio.subprocess.PIPE,
                                             stderr=asyncio.subprocess.STDOUT)
    try:
        output = []
        while line := await asyncio.wait_for(p.stdout.readline(), 8):
            output.append(line.decode(errors="replace"))
            if b"Server is ready" in line:
                break
        else:
            raise AssertionError("startup failed: " + "".join(output)[-800:])
        yield dict(zip(("tcp", "ws", "mqtt"), address))
    finally:
        if p.returncode is None:
            p.terminate()
            try:
                await asyncio.wait_for(p.wait(), 5)
            except TimeoutError:
                p.kill()
                await p.wait()


def address(which, port, tls=None):
    return (f"{'wss' if tls else 'ws'}://{HOST}:{port}/nats"
            if which == "ws" else f"nats://{HOST}:{port}")


async def can_connect(which, port, login, expected, ident, tls=None):
    if which == "mqtt":
        return await mqtt_client(port, login, expected, ident, tls)
    if not expected:
        return await refused_nats(which, port, login, tls)
    client = await nats.connect(address(which, port, tls), allow_reconnect=False,
                                connect_timeout=2, tls=tls, **login.python())
    try:
        await subscription_barrier(client)
        return True
    finally:
        await client.close()


async def mqtt_client(port, login, expected, ident, tls=None):
    events, subscriptions, messages = Queue(), Queue(), Queue()
    client = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id=f"probe-{ident}",
                         clean_session=True, protocol=paho.MQTTv311,
                         reconnect_on_failure=False)
    if login.token:
        client.username_pw_set("client", login.token)
    elif login.user:
        client.username_pw_set(login.user, login.password)
    if tls:
        client.tls_set_context(tls)
    client.on_connect = lambda c, u, f, r, p: events.put(r.value == 0)
    client.on_disconnect = lambda *a: events.put(False)
    client.on_subscribe = lambda c, u, i, reasons, p: subscriptions.put(reasons[0].value)
    client.on_message = lambda c, u, m: messages.put(bytes(m.payload))
    client.connect(HOST, port)
    client.loop_start()
    try:
        admitted = await asyncio.to_thread(events.get, True, 3)
        assert admitted == expected, ("MQTT CONNACK admission", admitted, expected)
        if admitted:
            topic = f"auth/confirmation/{ident}"
            client.subscribe(topic, qos=1)
            assert await asyncio.to_thread(subscriptions.get, True, 3) == 1
            message = client.publish(topic, b"authorized", qos=1)
            await asyncio.to_thread(message.wait_for_publish, 3)
            assert await asyncio.to_thread(messages.get, True, 3) == b"authorized"
        return admitted
    finally:
        client.disconnect()
        client.loop_stop()


async def refused_nats(which, port, login, tls=None):
    # All commands are normal, local NATS handshaking. No PONG may follow an
    # unsuccessful CONNECT, even if a client buffers its initial commands.
    cmd = (b"CONNECT " + json.dumps({"verbose": False, **login.native()}).encode() +
           b"\r\nPING\r\n")
    if which == "ws":
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(address(which, port, tls), ssl=tls) as ws:
                info = await ws.receive()
                assert b"INFO " in info.data
                await ws.send_bytes(cmd)
                msg = await ws.receive()
                assert isinstance(msg.data, bytes) and b"-ERR" in msg.data and b"PONG" not in msg.data
    else:
        rd, wr = await asyncio.open_connection(HOST, port)
        try:
            assert (await rd.readline()).startswith(b"INFO ")
            wr.write(cmd)
            await wr.drain()
            msg = await rd.readline()
            assert b"-ERR" in msg and b"PONG" not in msg
        finally:
            wr.close()
            await wr.wait_closed()
    return False


async def matrix(exe, path, global_auth, ws_auth, mqtt_auth, probes):
    async with broker(exe, path, global_auth, ws_auth, mqtt_auth) as listeners:
        actual = {}
        for i, (which, title, login, expected) in enumerate(probes):
            actual[f"{which}:{title}"] = await can_connect(which, listeners[which], login, expected, i)
        return actual


async def replacement(exe, path, global_auth, tcp_login):
    return await matrix(exe, path, global_auth, WS_OVERRIDE, MQTT_OVERRIDE, [
        ("tcp", "native", tcp_login, True),
        ("ws", "own-username", WS, True),
        ("mqtt", "own-token", MQTT_TOKEN, True),
        ("ws", "native-credential", tcp_login, False),
        ("mqtt", "native-credential", tcp_login, False),
        ("ws", "incorrect-password", WRONG, False),
        ("mqtt", "no-credential", NONE, False),
    ])


async def override_only(exe, path):
    return await replacement(exe, path, "", NONE)


async def alternative_credentials(exe, path):
    return await matrix(exe, path, GLOBAL_TOKEN,
                        'authorization {token:"fixture-web-token"}',
                        'authentication { user:"mqtt", password:"fixture-mqtt-password" }', [
        ("tcp", "native-token", GLOBAL, True),
        ("ws", "own-token", Login(token="fixture-web-token"), True),
        ("mqtt", "own-user", MQTT, True),
        ("ws", "native-token-refused", GLOBAL, False),
        ("mqtt", "native-token-refused", GLOBAL, False),
    ])


async def inherited(exe, path):
    return await matrix(exe, path, GLOBAL_TOKEN, "authorization { timeout:0 }",
                        'authentication { timeout:0 }', [
        ("tcp", "global-token", GLOBAL, True), ("ws", "global-token", GLOBAL, True),
        ("mqtt", "global-token", GLOBAL, True), ("ws", "no-token", NONE, False),
        ("mqtt", "wrong-token", MQTT_TOKEN, False),
    ])


async def types(exe, path):
    return await matrix(exe, path, GLOBAL_USERS, "", "", [
        ("tcp", "standard", TCP, True), ("ws", "websocket", WS, True),
        ("mqtt", "mqtt", MQTT, True), ("ws", "standard", TCP, False),
        ("tcp", "websocket", WS, False), ("mqtt", "websocket", WS, False),
        ("ws", "mqtt", MQTT, False),
    ])


async def no_auth_user(exe, path):
    return await matrix(exe, path, GLOBAL_USERS, 'no_auth_user:"guest"', 'no_auth_user:"guest"', [
        ("tcp", "no-credential", NONE, False), ("ws", "explicit-anonymous", NONE, True),
        ("mqtt", "explicit-anonymous", NONE, True), ("ws", "bad-password-is-not-guest", WRONG, False),
        ("mqtt", "bad-password-is-not-guest", Login("mqtt", "wrong"), False),
        ("ws", "other-allowed-user", WS, True),
    ])


async def persistent_override(exe, path):
    async with broker(exe, path, GLOBAL_TOKEN, "", MQTT_OVERRIDE) as addr:
        async with mqtt_wire(addr["mqtt"], MQTT_TOKEN.token, "session") as saved:
            await saved.sub("durable/authorized", 1)
        async with mqtt_wire(addr["mqtt"], MQTT_TOKEN.token, "source", clean=True) as source:
            await source.publish("durable/authorized", b"saved with listener identity", 1)
    async with broker(exe, path, GLOBAL_TOKEN, "", MQTT_OVERRIDE) as addr:
        await mqtt_client(addr["mqtt"], GLOBAL, False, 99)
        async with mqtt_wire(addr["mqtt"], MQTT_TOKEN.token, "session", present=True) as saved:
            await saved.message("durable/authorized", b"saved with listener identity", 1)
            await saved.ping()
            await saved.quiet()
    return {"resumed_with_listener_token": True, "global_token_rejected": True}


async def secure_overrides(exe, path):
    certs(path)
    verified = ssl.create_default_context(cafile=path / "ca.crt")
    verified.load_cert_chain(path / "client.crt", path / "client.key")
    no_client_cert = ssl.create_default_context(cafile=path / "ca.crt")
    async with broker(exe, path, GLOBAL_TOKEN, WS_OVERRIDE, MQTT_OVERRIDE, secure=True) as addr:
        result = {
            "wss_mtls_listener_username": await can_connect("ws", addr["ws"], WS, True, 80, verified),
            "wss_mtls_global_token": await can_connect("ws", addr["ws"], GLOBAL, False, 81, verified),
            "mqtt_mtls_listener_token": await can_connect("mqtt", addr["mqtt"], MQTT_TOKEN, True, 82, verified),
            "mqtt_mtls_global_token": await can_connect("mqtt", addr["mqtt"], GLOBAL, False, 83, verified),
        }
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(address("ws", addr["ws"], no_client_cert),
                                              ssl=no_client_cert):
                    raise AssertionError("WSS upgrade accepted without a required client certificate")
        except (aiohttp.ClientConnectionError, ssl.SSLError):
            pass
        result["wss_no_client_certificate"] = False
        try:
            admitted = await mqtt_client(addr["mqtt"], MQTT_TOKEN, False, 84, no_client_cert)
        except (ssl.SSLError, ConnectionError):
            admitted = False
        result["mqtt_no_client_certificate"] = admitted
        return result


async def info_flag_and_timeout(exe, path):
    async with broker(exe, path, "authorization { timeout:3 }",
                      'authorization { token:"fixture-web-only", timeout:0.2 }',
                      'authorization { token:"fixture-mqtt-token", timeout:0.2 }') as addr:
        rd, wr = await asyncio.open_connection(HOST, addr["tcp"])
        try:
            info = await rd.readline()
            assert not json.loads(info[5:]).get("auth_required", False)
        finally:
            wr.close()
            await wr.wait_closed()
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(address("ws", addr["ws"])) as ws:
                info = await ws.receive()
                assert json.loads(info.data[5:]).get("auth_required") is True
                start = time.monotonic()
                reply = await ws.receive()
                assert b"Authentication Timeout" in reply.data
                assert 0.10 <= time.monotonic() - start < 1.25
        rd, wr = await asyncio.open_connection(HOST, addr["mqtt"])
        try:
            start = time.monotonic()
            # A nonzero MQTT CONNACK or close are rejected connections; do not
            # normalize a successful CONNACK into a timeout.
            actual = await rd.read()
            assert not actual or actual[:4] == b"\x20\x02\x00\x05"
            assert 0.10 <= time.monotonic() - start < 1.25
        finally:
            wr.close()
            await wr.wait_closed()
    return {"tcp_advertises_auth": False, "ws_advertises_auth": True,
            "ws_listener_timeout": True, "mqtt_listener_timeout": True}


async def config_conflicts(exe, path):
    cases = {
        "ws_override_with_global_user_list": (GLOBAL_USERS, WS_OVERRIDE, ""),
        "mqtt_override_with_global_user_list": (GLOBAL_USERS, "", MQTT_OVERRIDE),
        "ws_unknown_guest": (GLOBAL_USERS, 'no_auth_user:"unknown"', ""),
        "mqtt_unknown_guest": (GLOBAL_USERS, "", 'no_auth_user:"unknown"'),
        "ws_nested_users_not_supported": ("", 'authorization { users:[{user:"a",pass:"b"}] }', ""),
        "mqtt_nested_users_not_supported": ("", "", 'authorization { users:[{user:"a",pass:"b"}] }'),
    }
    for name, options in cases.items():
        (path / "invalid.conf").write_text(make_config(19995, 19996, 19997, *options))
        program = await asyncio.create_subprocess_exec(exe, "-t", "-c", "invalid.conf", cwd=path,
                                                        stdout=asyncio.subprocess.DEVNULL,
                                                        stderr=asyncio.subprocess.DEVNULL)
        assert await program.wait() == 1, name
    return {name: "refused" for name in cases}


CASES = {
    "listener_overrides_global_token": lambda *args: replacement(*args, GLOBAL_TOKEN, GLOBAL),
    "listener_overrides_global_simple_user": lambda *args: replacement(*args, GLOBAL_USER, TCP),
    "listener_only_auth": override_only,
    "listener_token_ws_and_username_mqtt": alternative_credentials,
    "inheritance": inherited,
    "configured_user_connection_types": types,
    "listener_no_auth_user": no_auth_user,
    "durable_mqtt_listener_identity": persistent_override,
    "listener_credential_and_mtls_both_required": secure_overrides,
    "listener_info_and_deadline": info_flag_and_timeout,
    "ordinary_config_conflicts": config_conflicts,
}


async def run(exe, expected_sha, label, cases):
    with tempfile.TemporaryDirectory(prefix="nats-auth-exe-") as copy:
        b = Path(copy) / "nats-server"
        shutil.copy2(exe.resolve(strict=True), b)
        sha = hashlib.sha256(b.read_bytes()).hexdigest()
        if expected_sha and expected_sha != sha:
            raise AssertionError(f"{label} executable changed")
        results = {}
        for case in cases:
            with tempfile.TemporaryDirectory(prefix="nats-auth-listeners-") as tmp:
                try:
                    async with asyncio.timeout(25):
                        report = await CASES[case](b, Path(tmp))
                    results[case] = {"status": "PASS", "observed": report}
                except Exception as e:
                    results[case] = {"status": "FAIL", "error": f"{type(e).__name__}: {e}"}
                print(label, case, results[case], flush=True)
        return {"sha256": sha, "cases": results}


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path)
    parser.add_argument("--expect-go")
    parser.add_argument("--expect-rust")
    parser.add_argument("--case", action="append", choices=CASES)
    parser.add_argument("--json", type=Path, required=True)
    args = parser.parse_args()
    cases = args.case or list(CASES)
    report = {"harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              "go": await run(args.go, args.expect_go, "go", cases)}
    passed = all(x["status"] == "PASS" for x in report["go"]["cases"].values())
    if passed and args.rust:
        report["rust"] = await run(args.rust, args.expect_rust, "rust", cases)
        report["comparison"] = {k: "MATCH" if report["go"]["cases"][k] ==
                                 report["rust"]["cases"][k] else "GAP" for k in cases}
        passed = set(report["comparison"].values()) == {"MATCH"}
    args.json.write_text(json.dumps(report, indent=2) + "\n")
    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    asyncio.run(main())
