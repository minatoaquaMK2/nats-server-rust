#!/usr/bin/env python3
"""Ordinary local WebSocket config and RFC 7692 comparisons against NATS Go."""
import argparse
import asyncio
from contextlib import asynccontextmanager
import hashlib
import importlib.metadata
import json
from pathlib import Path
import secrets
import shutil
import ssl
import tempfile

import aiohttp
import nats
from client_interop import HOST, PAYLOAD, certs, ports, subscription_barrier

FIXTURE_ORIGIN = "https://local-fixture.example"
RESPONSE_FIELDS = {"X-Fixture": "confirmed", "X-Surface": "websocket"}
RESERVED = (
    "Host", "Content-Length", "Connection", "Upgrade", "Nats-No-Masking",
    "Sec-WebSocket-Accept", "Sec-WebSocket-Extensions"
)


def config(tcp, ws, token, setting, secure):
    tls = ('tls { cert_file: "server.crt", key_file: "server.key", '
           'ca_file: "ca.crt", verify: true }') if secure else 'no_tls: true'
    return (f'listen: "{HOST}:{tcp}"\n'
            f'authorization {{ token: "{token}" }}\n'
            f'ws {{ listen: "{HOST}:{ws}", {tls}, {setting}, '
            f'allowed_origins: ["{FIXTURE_ORIGIN}"] }}\n')


@asynccontextmanager
async def broker(binary, path, token, setting, secure=False):
    tcp, ws = ports()
    (path / "nats.conf").write_text(config(tcp, ws, token, setting, secure))
    proc = await asyncio.create_subprocess_exec(
        binary, "-c", "nats.conf", cwd=path,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )
    try:
        lines = []
        while line := await asyncio.wait_for(proc.stdout.readline(), 8):
            lines.append(line.decode(errors="replace").replace(token, "(token)"))
            if b"Server is ready" in line:
                break
        else:
            raise RuntimeError("server did not start: " + "".join(lines)[-1000:])
        yield tcp, ws
    finally:
        if proc.returncode is None:
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 3)
            except TimeoutError:
                proc.kill()
                await proc.wait()


class Commands:
    def __init__(self, ws):
        self.ws = ws
        self.buffer = bytearray()

    async def fill(self):
        msg = await self.ws.receive()
        assert msg.type == aiohttp.WSMsgType.BINARY, (msg.type, str(msg.data)[:100])
        self.buffer.extend(msg.data)

    async def line(self):
        while b"\r\n" not in self.buffer:
            await self.fill()
        i = self.buffer.index(b"\r\n") + 2
        result = bytes(self.buffer[:i])
        del self.buffer[:i]
        return result

    async def read(self, length):
        while len(self.buffer) < length:
            await self.fill()
        result = bytes(self.buffer[:length])
        del self.buffer[:length]
        return result


def compression_seen(capture):
    """Passively count normal data frames flagged as compressed."""
    end = capture.index(b"\r\n\r\n") + 4
    frames = 0
    while len(capture) >= end + 2:
        flags, size = capture[end:end+2]
        end += 2
        masked = size & 128
        size &= 127
        if size in (126, 127):
            width = 2 if size == 126 else 8
            if len(capture) < end + width:
                break
            size = int.from_bytes(capture[end:end+width], "big")
            end += width
        end += size + (4 if masked else 0)
        if end > len(capture):
            break
        if flags & 64 and flags & 15 in (1, 2):
            frames += 1
    return frames > 0


@asynccontextmanager
async def capture_proxy(port):
    """Byte-transparent, loopback-only relay for read-only RSV1 observation."""
    rx, tx = bytearray(), bytearray()
    pending = set()

    async def pump(reader, writer, capture):
        while data := await reader.read(32768):
            if len(capture) + len(data) <= 2 << 20:
                capture.extend(data)
            writer.write(data)
            await writer.drain()

    async def connected(reader, writer):
        task = asyncio.current_task()
        pending.add(task)
        other = None
        a = b = None
        try:
            upstream, other = await asyncio.open_connection(HOST, port)
            a = asyncio.create_task(pump(reader, other, tx))
            b = asyncio.create_task(pump(upstream, writer, rx))
            await asyncio.wait([a, b], return_when=asyncio.FIRST_COMPLETED)
        finally:
            jobs = [j for j in (a, b) if j is not None]
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
            writer.close()
            if other:
                other.close()
            pending.discard(task)

    async with await asyncio.start_server(connected, HOST, 0) as listener:
        try:
            yield listener.sockets[0].getsockname()[1], rx, tx
        finally:
            tasks = list(pending)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


def trace_headers(seen):
    tracer = aiohttp.TraceConfig()

    async def on_end(_, __, params):
        seen.append(params.response.headers.copy())

    tracer.on_request_end.append(on_end)
    return tracer


async def application(ws, native, token):
    read = Commands(ws)
    assert (await read.line()).startswith(b"INFO ")
    await ws.ping(b"check-protocol-ping")
    command = json.dumps({"verbose": False, "auth_token": token, "headers": True})
    await ws.send_bytes(b"CONNECT " + command.encode() + b"\r\nSUB app.from.nats 1\r\nPING\r\n")
    assert await read.line() == b"PONG\r\n"
    subscriber = await native.subscribe("app.from.web")
    await subscription_barrier(native)
    payload_native = PAYLOAD[::-1]
    await native.publish("app.from.nats", payload_native)
    await native.flush()
    assert await read.line() == f"MSG app.from.nats 1 {len(payload_native)}\r\n".encode()
    assert await read.read(len(payload_native) + 2) == payload_native + b"\r\n"
    await ws.send_bytes(f"PUB app.from.web {len(PAYLOAD)}\r\n".encode() + PAYLOAD + b"\r\n")
    actual = await subscriber.next_msg(timeout=4)
    assert actual.data == PAYLOAD
    await ws.send_str("PING\r\n")
    assert await read.line() == b"PONG\r\n"


@asynccontextmanager
async def direct(port):
    yield port, None, None


async def runtime(binary, path, setup, secure, offer, capture=False):
    token = secrets.token_hex(20)
    setting = 'headers { "X-Fixture": "confirmed", "X-Surface": "websocket" }'
    if setup:
        setting += ", " + setup
    expected = setup.endswith("true") and offer
    async with broker(binary, path, token, setting, secure) as (tcp, ws_port):
        tls = None
        scheme = "wss" if secure else "ws"
        if secure:
            tls = ssl.create_default_context(cafile=path / "ca.crt")
            tls.load_cert_chain(path / "client.crt", path / "client.key")
        native = await nats.connect(f"nats://{HOST}:{tcp}", token=token, allow_reconnect=False)
        try:
            rejected = []
            async with aiohttp.ClientSession(trace_configs=[trace_headers(rejected)]) as http:
                try:
                    async with http.ws_connect(f"{scheme}://{HOST}:{ws_port}/nats",
                                               ssl=tls, origin="http://blocked.example",
                                               compress=15 if offer else 0):
                        raise AssertionError("forbidden origin was upgraded")
                except aiohttp.WSServerHandshakeError as err:
                    assert err.status == 403
                    assert all(key not in err.headers for key in RESPONSE_FIELDS)

            observed = []
            async with (capture_proxy(ws_port) if capture else direct(ws_port)) as (port, rx, tx):
                async with aiohttp.ClientSession(trace_configs=[trace_headers(observed)]) as http:
                    async with http.ws_connect(f"{scheme}://{HOST}:{port}/nats",
                                               ssl=tls, origin=FIXTURE_ORIGIN,
                                               compress=15 if offer else 0) as ws:
                        header = observed[-1]
                        assert all(header.get(k) == v for k, v in RESPONSE_FIELDS.items())
                        extension = header.get("Sec-WebSocket-Extensions", "")
                        params = {x.strip() for x in extension.split(";") if x.strip()}
                        assert params == ({"permessage-deflate", "server_no_context_takeover",
                                           "client_no_context_takeover"} if expected else set()), params
                        assert bool(ws.compress) == expected
                        await application(ws, native, token)
                    wire = None if rx is None else [compression_seen(rx), compression_seen(tx)]
                    if wire is not None:
                        assert wire == [expected, expected], wire

            async with aiohttp.ClientSession() as http:
                async with http.ws_connect(f"{scheme}://{HOST}:{ws_port}/nats", ssl=tls,
                                           origin=FIXTURE_ORIGIN, compress=15 if offer else 0) as ws:
                    read = Commands(ws)
                    assert (await read.line()).startswith(b"INFO ")
                    await ws.send_str('CONNECT {"verbose":false}\r\nPING\r\n')
                    assert (await read.line()).startswith(b"-ERR")

            # nats-py uses WS without asking for compression. Prove an
            # unchanged application client also works on the enabled listener.
            tunneled = await nats.connect(
                f"{scheme}://{HOST}:{ws_port}/nats", token=token, tls=tls,
                ws_connection_headers={"Origin": FIXTURE_ORIGIN}, allow_reconnect=False)
            try:
                await subscription_barrier(tunneled)
            finally:
                await tunneled.close()
            return {
                "custom_headers": RESPONSE_FIELDS, "wrong_origin": 403,
                "unauthenticated_nats_connect_rejected": True,
                "negotiated": sorted(params), "wire_RSV1_server_client": wire,
                "bytes_each_way": len(PAYLOAD), "payload_match": True,
                "unmodified_nats_py_websocket": True,
            }
        finally:
            await native.close()


async def config_admission(binary, path):
    valid = 'headers { "X-Example": "safe value" }, compression: false'
    configurations = {"valid": valid, "nonstring": 'headers { "X-Example": true }'}
    for hdr in RESERVED:
        configurations[hdr] = f'headers {{ "{hdr}": "not configurable" }}'
    result = {}
    for name, setting in configurations.items():
        (path / "check.conf").write_text(config(43211, 43212, "local-fixture", setting, False))
        proc = await asyncio.create_subprocess_exec(binary, "-t", "-c", "check.conf", cwd=path,
                                                   stdout=asyncio.subprocess.DEVNULL,
                                                   stderr=asyncio.subprocess.DEVNULL)
        code = await asyncio.wait_for(proc.wait(), 5)
        assert code == (0 if name == "valid" else 1), (name, code)
        result[name] = code == 0
    return result


CASES = {
    "custom_default_ignores_offer": lambda *a: runtime(*a, "", False, True, True),
    "custom_ws_offer_ignored": lambda *a: runtime(*a, "compression: false", False, True, True),
    "custom_wss_mtls": lambda *a: runtime(*a, "compression: false", True, False),
    "custom_admission": config_admission,
    "deflate_ws": lambda *a: runtime(*a, "compression: true", False, True, True),
    "deflate_alias_wss_mtls": lambda *a: runtime(*a, "compress: true", True, True),
    "deflate_option_without_offer": lambda *a: runtime(*a, "compression: true", False, False, True),
}


async def suite(path, label, expected_sha, selected):
    with tempfile.TemporaryDirectory(prefix="nats-ws-version-") as tmp:
        target = Path(tmp) / "nats-server"
        shutil.copy2(path.resolve(strict=True), target)
        sha = hashlib.sha256(target.read_bytes()).hexdigest()
        if expected_sha and sha != expected_sha:
            raise RuntimeError(f"{label} binary digest changed: {sha}")
        result = {"sha256": sha, "cases": {}}
        for name in selected:
            with tempfile.TemporaryDirectory(prefix="nats-ws-extensions-") as case:
                work = Path(case)
                certs(work)
                try:
                    async with asyncio.timeout(12):
                        observed = await CASES[name](target, work)
                except Exception as err:
                    value = {"status": "FAIL", "error": f"{type(err).__name__}: {err}"}
                else:
                    value = {"status": "PASS", "observed": observed}
                result["cases"][name] = value
                print(label, name, value["status"], value.get("error", ""), flush=True)
    return result


async def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--go", required=True, type=Path)
    cli.add_argument("--rust", type=Path)
    cli.add_argument("--expect-go")
    cli.add_argument("--expect-rust")
    cli.add_argument("--case", action="append", choices=CASES)
    cli.add_argument("--json", required=True, type=Path)
    args = cli.parse_args()
    cases = args.case or list(CASES)
    report = {
        "harness_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "aiohttp": importlib.metadata.version("aiohttp"),
        "nats-py": importlib.metadata.version("nats-py"),
        "go": await suite(args.go, "go", args.expect_go, cases),
    }
    calibrated = all(r["status"] == "PASS" for r in report["go"]["cases"].values())
    if calibrated and args.rust:
        report["rust"] = await suite(args.rust, "rust", args.expect_rust, cases)
        report["comparison"] = {name: "MATCH" if report["go"]["cases"][name] ==
                                report["rust"]["cases"][name] else "GAP" for name in cases}
        calibrated = set(report["comparison"].values()) == {"MATCH"}
    args.json.write_text(json.dumps(report, indent=2) + "\n")
    raise SystemExit(0 if calibrated else 1)


if __name__ == "__main__":
    asyncio.run(main())
