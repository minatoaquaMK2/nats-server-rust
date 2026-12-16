#!/usr/bin/env python3
"""Run unmodified nats-py against the supplied local nats-server binary.

Requires Python 3.11+, OpenSSL CLI, nats-py and aiohttp. No persistent key
material, no externally exposed sockets, no downloaded server or client code.
"""
import argparse
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import hashlib
import importlib.metadata
import json
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import tempfile

import aiohttp
import nats

HOST = "127.0.0.1"
PAYLOAD = bytes(range(256)) * 769
CASES = ("info_then_tls", "tls_then_info", "tls_auto", "tls_optional", "tls_cli",
         "ws", "wss", "tls_and_wss")


def certs(directory):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=directory, check=True,
                       capture_output=True, timeout=15)

    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes"]
    openssl("req", "-x509", *key, "-days", "2", "-subj", "/CN=NATS Test CA",
            "-keyout", "ca.key", "-out", "ca.crt", "-addext",
            "basicConstraints=critical,CA:TRUE", "-addext",
            "keyUsage=critical,keyCertSign,cRLSign")
    for name, purpose in (("server", "serverAuth"), ("client", "clientAuth")):
        openssl("req", "-new", *key, "-subj", f"/CN=NATS Test {name}",
                "-keyout", f"{name}.key", "-out", f"{name}.csr")
        (directory / "extensions").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
            f"extendedKeyUsage={purpose}\nsubjectAltName=DNS:localhost,IP:{HOST}\n")
        openssl("x509", "-req", "-in", f"{name}.csr", "-CA", "ca.crt",
                "-CAkey", "ca.key", "-CAcreateserial", "-days", "2",
                "-extfile", "extensions", "-out", f"{name}.crt")


def ports():
    with socket.socket() as a, socket.socket() as b:
        a.bind((HOST, 0))
        b.bind((HOST, 0))
        return a.getsockname()[1], b.getsockname()[1]


def configuration(case, tcp, ws, token):
    cli = []
    tls = 'cert_file: "server.crt", key_file: "server.key", ca_file: "ca.crt"'
    config = [f"listen: {HOST}:{tcp}", f'authorization {{ token: "{token}" }}']
    if case == "info_then_tls":
        config.append(f'tls {{ {tls}, min_version: "1.2", timeout: 3 }}')
    elif case == "tls_then_info":
        config.append(f'tls {{ {tls}, verify: true, handshake_first: true, min_version: "1.3" }}')
    elif case == "tls_auto":
        config.append(f'tls {{ {tls}, handshake_first: "auto" }}')
    elif case == "tls_optional":
        config.append(f"tls {{ {tls}, verify: optional }}")
    elif case == "tls_cli":
        cli = ["--tls", "--tlscert", "server.crt", "--tlskey", "server.key",
               "--tlscacert", "ca.crt", "--tlsverify"]
    elif case == "ws":
        config.append(f'websocket {{ listen: "{HOST}:{ws}", no_tls: true, '
                      f'same_origin: true, allowed_origins: ["http://{HOST}:{ws}"], '
                      'handshake_timeout: "3s", compression: false }')
    elif case in ("wss", "tls_and_wss"):
        config.append(f'ws {{ host: "{HOST}", port: {ws}, same_origin: true, '
                      f'tls {{ {tls}, verify: true }} }}')
        if case == "tls_and_wss":
            config.append(f'tls {{ {tls}, verify: true }}')
    return "\n".join(config) + "\n", cli


@asynccontextmanager
async def server(binary, directory, case, tcp, ws, token):
    config, extra = configuration(case, tcp, ws, token)
    (directory / "server.conf").write_text(config)
    proc = await asyncio.create_subprocess_exec(
        binary, "-c", "server.conf", *extra, cwd=directory,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    try:
        messages = []
        async with asyncio.timeout(10):
            while line := await proc.stdout.readline():
                messages.append(line.decode(errors="replace").replace(token, "<redacted>"))
                if b"Server is ready" in line:
                    break
            else:
                raise RuntimeError("server startup failed: " + "".join(messages)[-750:])
        yield
    finally:
        if proc.returncode is None:
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 3)
            except TimeoutError:
                proc.kill()
                await proc.wait()


def endpoints(case, tcp, ws):
    # Tuple: URL, TLS-first, send client certificate.
    tls = f"tls://{HOST}:{tcp}"
    native = f"nats://{HOST}:{tcp}"
    if case == "tls_auto":
        return (tls, True, False), (tls, False, False)
    if case == "tls_optional":
        return (tls, False, True), (tls, False, False)
    if case in ("ws", "wss", "tls_and_wss"):
        secure = case != "ws"
        address = f"{'wss' if secure else 'ws'}://{HOST}:{ws}/nats"
        other = (tls, False, True) if case == "tls_and_wss" else (native, False, False)
        return (address, False, secure), other
    return ((tls, case == "tls_then_info", case in ("tls_then_info", "tls_cli")),) * 2


def client_options(endpoint, directory, ws, token):
    url, first, client_cert = endpoint
    options = dict(servers=[url], token=token, allow_reconnect=False,
                   connect_timeout=3, tls_handshake_first=first)
    if url.startswith(("tls:", "wss:")):
        ctx = ssl.create_default_context(cafile=directory / "ca.crt")
        if client_cert:
            ctx.load_cert_chain(directory / "client.crt", directory / "client.key")
        options["tls"] = ctx
    if url.startswith("ws"):
        origin = "https" if url.startswith("wss:") else "http"
        options["ws_connection_headers"] = {"Origin": f"{origin}://{HOST}:{ws}"}
    return options


async def subscription_barrier(nc):
    # nats-py queues SUB through its flusher, whereas flush() may emit
    # PING immediately. A same-client sentinel proves all earlier SUBs
    # reached the broker before a different client starts publishing.
    topic = "ready." + secrets.token_hex(12)
    ready = await nc.subscribe(topic)
    try:
        await nc.publish(topic, b"ready")
        message = await ready.next_msg(timeout=3)
        assert message.data == b"ready"
    finally:
        await ready.unsubscribe()


async def exercise(binary, directory, case):
    tcp, ws = ports()
    token = secrets.token_hex(20)
    async with server(binary, directory, case, tcp, ws, token), AsyncExitStack() as stack:
        clients = []
        for endpoint in endpoints(case, tcp, ws):
            nc = await nats.connect(**client_options(endpoint, directory, ws, token))
            stack.push_async_callback(nc.close)
            assert nc.is_connected and nc.client_id is not None
            clients.append(nc)
        sender, receiver = clients

        async def reply(message):
            assert message.data == PAYLOAD and message.headers["Case"] == case
            await receiver.publish(message.reply, message.data[::-1], headers={"Case": case})

        await receiver.subscribe("interop.*", cb=reply)
        await subscription_barrier(receiver)
        response = await sender.request(f"interop.{case}", PAYLOAD, headers={"Case": case}, timeout=4)
        assert response.data == PAYLOAD[::-1] and response.headers["Case"] == case
        if case == "ws":
            async with aiohttp.ClientSession() as http:
                try:
                    async with http.ws_connect(f"ws://{HOST}:{ws}/nats",
                                               origin="https://example.test"):
                        raise AssertionError("a nonmatching browser origin was accepted")
                except aiohttp.WSServerHandshakeError as error:
                    assert error.status == 403


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args()
    binary = args.server.resolve(strict=True)
    report = {
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "nats-py": importlib.metadata.version("nats-py"),
        "aiohttp": importlib.metadata.version("aiohttp"),
        "payload_bytes_each_way": len(PAYLOAD),
        "results": {},
    }
    with tempfile.TemporaryDirectory(prefix="nats-interop-") as path:
        directory = Path(path)
        certs(directory)
        for case in CASES:
            try:
                async with asyncio.timeout(20):
                    await exercise(binary, directory, case)
            except Exception as error:
                result = f"FAIL: {type(error).__name__}: {error}"
            else:
                result = "PASS"
            report["results"][case] = result
            print(case, result, flush=True)
    if args.json:
        args.json.write_text(json.dumps(report, indent=2) + "\n")
    if any(v != "PASS" for v in report["results"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
