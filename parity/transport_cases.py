"""Real, local TLS, WebSocket and MQTT 3.1.1 round trips; no client libraries."""
from __future__ import annotations

import base64
import contextlib
import hashlib
import os
import socket
import ssl
import subprocess
import tempfile
import time
from pathlib import Path

from wire import LOCAL, TIMEOUT, Message as M, Wire, check, ports, publish, run, same


def opened(port):
    end = time.monotonic() + TIMEOUT
    while True:
        try:
            return socket.create_connection((LOCAL, port), timeout=TIMEOUT)
        except ConnectionRefusedError:
            if time.monotonic() >= end:
                raise
            time.sleep(0.02)


def roundtrip(c):
    hdr = b"NATS/1.0\r\nSample: value\r\n\r\n"
    body = bytes(range(256))
    result = c.flush(b"SUB demo.* id\r\n" + publish("demo.data", body, "reply", hdr))
    return same(result, [M("demo.data", "id", "reply", hdr, body)])


@contextlib.contextmanager
def certificate():
    # Disposable, self-signed SAN for localhost; the client trusts this test cert only.
    with tempfile.TemporaryDirectory() as tmp:
        cert = Path(tmp) / "server.crt"
        key = Path(tmp) / "server.key"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                        "-days", "1", "-keyout", str(key), "-out", str(cert)], check=True,
                       capture_output=True, stdin=subprocess.DEVNULL, timeout=10)
        ctx = ssl.create_default_context(cafile=str(cert))
        yield tmp, f'cert_file: "{cert}", key_file: "{key}"', ctx


def tls_check(exe, first):
    with certificate() as (directory, config, ctx):
        cfg = "tls { " + config + (", handshake_first: true" if first else "") + " }\n"
        with run(exe, config=cfg, directory=directory) as clients:
            with opened(clients.port) as sock:
                if first:
                    with Wire(ctx.wrap_socket(sock, server_hostname="localhost")) as c:
                        return roundtrip(c.connect())
                with Wire(sock) as c:
                    same(c.info.get("tls_required"), True, "expected TLS after INFO")
                    same(len(c.buf), 0)
                    c.sock = ctx.wrap_socket(sock, server_hostname="localhost")
                    return roundtrip(c.connect())


def exact(sock, n):
    data = bytearray()
    while len(data) < n:
        buf = sock.recv(n - len(data))
        if not buf:
            raise EOFError(f"truncated frame ({len(data)} of {n} bytes)")
        data.extend(buf)
    return bytes(data)


class WebSocket:
    """Socket adapter for small binary messages, with no negotiated compression."""
    def __init__(self, sock, port):
        self.sock = sock
        self.continuation = False
        key = base64.b64encode(os.urandom(16))
        sock.sendall(f"GET / HTTP/1.1\r\nHost: {LOCAL}:{port}\r\n".encode()
                     + b"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                     + b"Sec-WebSocket-Key: " + key + b"\r\n\r\n")
        headers = bytearray()
        while not headers.endswith(b"\r\n\r\n"):
            headers.extend(exact(sock, 1))
            check(len(headers) < 16384, "incomplete websocket handshake")
        status, *lines = bytes(headers).strip().split(b"\r\n")
        same(status.split()[:2], [b"HTTP/1.1", b"101"], "websocket upgrade")
        fields = {k.lower(): v.strip() for k, v in (line.split(b":", 1) for line in lines)}
        same(fields[b"upgrade"].lower(), b"websocket")
        magic = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        same(fields[b"sec-websocket-accept"], base64.b64encode(hashlib.sha1(key + magic).digest()))

    def sendall(self, payload, opcode=2):
        mask = os.urandom(4)
        n = len(payload)
        check(n < 65536, "fixture sends short messages only")
        ln = bytes([0x80 | n]) if n < 126 else b"\xfe" + n.to_bytes(2, "big")
        framed = bytes(v ^ mask[i % 4] for i, v in enumerate(payload))
        self.sock.sendall(bytes([0x80 | opcode]) + ln + mask + framed)

    def recv(self, size):
        for _ in range(24):
            op, ln = exact(self.sock, 2)
            check(not op & 0x70 and not ln & 0x80, "unexpected RSV/mask")
            sz = ln if ln < 126 else int.from_bytes(exact(self.sock, 2 if ln == 126 else 8), "big")
            check(sz <= size, "unexpectedly large websocket frame")
            payload = exact(self.sock, sz)
            kind = op & 0x0F
            if kind == 9:
                self.sendall(payload, opcode=10)
                continue
            same(kind, 0 if self.continuation else 2, "expected binary websocket data")
            self.continuation = not op & 0x80
            if payload:
                return payload
        raise AssertionError("expected binary data after control frames")

    def close(self):
        self.sock.close()

    def settimeout(self, value):
        self.sock.settimeout(value)


def ws_roundtrip(exe, config="no_tls: true", ctx=None):
    client, port = ports(2)
    cfg = f'websocket {{listen: "{LOCAL}:{port}", {config} }}\n'
    with run(exe, config=cfg, client_port=client) as clients:
        with opened(port) as s, contextlib.ExitStack() as stack:
            sock = stack.enter_context(ctx.wrap_socket(s, server_hostname="localhost")) if ctx else s
            with Wire(WebSocket(sock, port)) as c:
                result = roundtrip(c.connect())
                plain = clients()
                same(plain.flush(b"SUB bridge a\r\n"), [])
                same(c.flush(publish("bridge", b"fromWS")), [])
                return [result, same(plain.event(), M("bridge", "a", body=b"fromWS"))]


def short(s):
    return len(s).to_bytes(2, "big") + s


def packet(kind, payload=b""):
    check(len(payload) < 128, "short MQTT fixtures only")
    return bytes([kind, len(payload)]) + payload


def read_packet(s):
    kind, length = exact(s, 2)
    check(length < 128, "large MQTT response not expected")
    return kind, exact(s, length)


@contextlib.contextmanager
def mqtt_server(exe):
    client, port = ports(2)
    cfg = f'''server_name: broker
jetstream {{ store_dir: "store" }}
mqtt {{listen: "{LOCAL}:{port}"}}
'''
    with run(exe, config=cfg, client_port=client) as clients:
        yield clients, port


@contextlib.contextmanager
def mqtt(port, name=b"demo01"):
    with opened(port) as s:
        s.sendall(packet(0x10, short(b"MQTT") + b"\x04\x02\x00\x1e" + short(name)))
        same(read_packet(s), (0x20, b"\x00\x00"), "MQTT CONNACK")
        s.sendall(packet(0xC0))
        same(read_packet(s), (0xD0, b""), "MQTT PINGRESP")
        yield s
        s.sendall(packet(0xE0))


def publish_mqtt(exe, qos):
    with mqtt_server(exe) as (clients, port):
        c = clients(headers=False)
        same(c.flush(b"SUB devices.* id\r\n"), [])
        with mqtt(port) as s:
            ident = b"\x00\x07" if qos else b""
            s.sendall(packet(0x30 | (qos << 1), short(b"devices/a") + ident + b"\x00data"))
            if qos == 1:
                same(read_packet(s), (0x40, ident), "MQTT PUBACK")
            if qos == 2:
                same(read_packet(s), (0x50, ident), "MQTT PUBREC")
                s.sendall(packet(0x62, ident))
                same(read_packet(s), (0x70, ident), "MQTT PUBCOMP")
            return same(c.event(), M("devices.a", "id", body=b"\x00data"))


def install(case):
    @case("transport")
    def tls_after_info(exe):
        return tls_check(exe, False)

    @case("transport")
    def tls_first(exe):
        return tls_check(exe, True)

    @case("transport")
    def websocket(exe):
        return ws_roundtrip(exe)

    @case("transport")
    def websocket_tls(exe):
        with certificate() as (_, config, ctx):
            return ws_roundtrip(exe, "tls {" + config + "}", ctx)

    @case("mqtt")
    def bridge_qos0(exe):
        return publish_mqtt(exe, 0)

    @case("mqtt")
    def bridge_qos1(exe):
        return publish_mqtt(exe, 1)

    @case("mqtt")
    def bridge_qos2(exe):
        return publish_mqtt(exe, 2)

    @case("mqtt")
    def subscribe(exe):
        with mqtt_server(exe) as (clients, port):
            c = clients()
            with mqtt(port) as s:
                s.sendall(packet(0x82, b"\x00\x01" + short(b"devices/+") + b"\x00"))
                same(read_packet(s), (0x90, b"\x00\x01\x00"), "MQTT SUBACK")
                same(c.flush(publish("devices.b", b"sample")), [])
                return same(read_packet(s), (0x30, short(b"devices/b") + b"sample"))

    @case("mqtt")
    def retained(exe):
        with mqtt_server(exe) as (_, port):
            with mqtt(port) as s:
                s.sendall(packet(0x33, short(b"retained/key") + b"\x00\x02remember"))
                same(read_packet(s), (0x40, b"\x00\x02"))
            with mqtt(port, b"other") as s:
                s.sendall(packet(0x82, b"\x00\x01" + short(b"retained/#") + b"\x00"))
                same(read_packet(s), (0x90, b"\x00\x01\x00"))
                return same(read_packet(s), (0x31, short(b"retained/key") + b"remember"))
