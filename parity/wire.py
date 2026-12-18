"""Small, dependency-free NATS client for conformance tests, not a general client."""
from __future__ import annotations

import contextlib
import json
import socket
import subprocess
import tempfile
import time
from pathlib import Path
from typing import NamedTuple

LOCAL = "127.0.0.1"
TIMEOUT = 3.0


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def same(actual, expected, note=""):
    if actual != expected:
        raise AssertionError(f"{note}: got {repr(actual)[:800]}, expected {repr(expected)[:800]}")
    return actual


def ports(count):
    # Do not issue any requests outside a private, ephemeral loopback fixture.
    with contextlib.ExitStack() as stack:
        reserved = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in reserved:
            sock.bind((LOCAL, 0))
        return [sock.getsockname()[1] for sock in reserved]


def enc(data):
    return json.dumps(data, separators=(",", ":")).encode()


class Message(NamedTuple):
    subject: str
    sid: str
    reply: str = ""
    header: bytes = b""
    body: bytes = b""


def publish(subject, body=b"", reply="", header=b""):
    raw = header + body
    fields = ["HPUB" if header else "PUB", subject]
    if reply:
        fields.append(reply)
    if header:
        fields.append(str(len(header)))
    fields.append(str(len(raw)))
    return " ".join(fields).encode() + b"\r\n" + raw + b"\r\n"


class Wire:
    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()
        self.sock.settimeout(TIMEOUT)
        line = self.line()
        check(line.startswith(b"INFO "), f"expected INFO: {line[:180]!r}")
        self.info = json.loads(line[5:])

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.sock.close()

    def send(self, payload):
        self.sock.sendall(payload)

    def pulled(self):
        block = self.sock.recv(65536)
        if not block:
            raise EOFError(f"closed with {len(self.buf)} bytes buffered")
        self.buf.extend(block)

    def line(self):
        while b"\r\n" not in self.buf:
            self.pulled()
            check(len(self.buf) < 1024 * 1024, "unbounded line")
        i = self.buf.index(b"\r\n")
        data = bytes(self.buf[:i])
        del self.buf[:i + 2]
        return data

    def exact(self, n):
        while len(self.buf) < n:
            self.pulled()
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def event(self):
        for _ in range(64):
            line = self.line()
            if line.startswith(b"INFO "):
                self.info.update(json.loads(line[5:]))
                continue
            if line == b"PING":
                self.send(b"PONG\r\n")
                continue
            if not line.startswith((b"MSG ", b"HMSG ")):
                return line
            fields = line.decode().split(" ")
            h = fields[0] == "HMSG"
            check(len(fields) in (4 + h, 5 + h) and all(fields), f"message frame: {line[:100]!r}")
            subject, sid = fields[1:3]
            reply = fields[3] if len(fields) == 5 + h else ""
            n = int(fields[-1])
            nh = int(fields[-2]) if h else 0
            check(0 <= nh <= n <= 8 * 1024 * 1024, f"header/body lengths: {nh}/{n}")
            data = self.exact(n)
            same(self.exact(2), b"\r\n", "message trailer")
            return Message(subject, sid, reply, data[:nh], data[nh:])
        raise AssertionError("too many asynchronous control lines")

    def flush(self, frames=b""):
        self.send(frames + b"PING\r\n")
        out = []
        for _ in range(4096):
            event = self.event()
            if event == b"PONG":
                return out
            out.append(event)
        raise AssertionError("no PONG")

    def connect(self, **options):
        settings = dict(verbose=False, pedantic=False, headers=True, protocol=1,
                        lang="parity", version="0.1", name="parity-client", echo=True)
        settings.update(options)
        expected = [b"+OK"] if settings["verbose"] else []
        same(self.flush(b"CONNECT " + enc(settings) + b"\r\n"), expected, "CONNECT")
        return self

    def request(self, subject, body=b"", header=b""):
        sid = "req"
        inbox = "_INBOX.parity"
        self.send(b"SUB " + inbox.encode() + b" req\r\nUNSUB req 1\r\n" +
                  publish(subject, body, reply=inbox, header=header))
        reply = self.event()
        check(isinstance(reply, Message) and reply.subject == inbox and reply.sid == sid,
              f"unexpected reply for {subject}: {str(reply)[:180]}")
        return reply


@contextlib.contextmanager
def run(executable, args=(), config=None, directory=None, client_port=None, monitor=False,
        ready_timeout=5):
    """Start one server with a fresh directory. Kill only this child on cleanup."""
    with contextlib.ExitStack() as stack:
        root = Path(directory) if directory else Path(stack.enter_context(tempfile.TemporaryDirectory()))
        port, http_port = ports(2)
        if client_port is not None:
            port = client_port
        cmd = [str(executable), "-a", LOCAL, "-p", str(port)]
        if monitor:
            cmd += ["-m", str(http_port)]
        if config is not None:
            file = root / "parity.conf"
            file.write_text(config)
            cmd += ["-c", str(file)]
        log = stack.enter_context(tempfile.TemporaryFile())
        proc = subprocess.Popen(cmd + list(args), stdin=subprocess.DEVNULL, stdout=log,
                                stderr=subprocess.STDOUT, cwd=root)

        def wire(**options):
            sock = None
            try:
                try:
                    sock = socket.create_connection((LOCAL, port), timeout=TIMEOUT)
                    client = Wire(sock)
                except (ConnectionError, EOFError):
                    # TCP can bind before startup validation. If it closes
                    # before INFO, let a failing child finish writing its
                    # real diagnostic before the outer log snapshot. Keep
                    # socket-only readiness for TLS-first callers of run().
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=min(0.25, ready_timeout))
                    raise
                return stack.enter_context(client).connect(**options)
            except BaseException:
                if sock is not None:
                    sock.close()
                raise

        wire.port, wire.http_port, wire.process, wire.root = port, http_port, proc, root
        try:
            deadline = time.monotonic() + ready_timeout
            while True:
                if proc.poll() is not None:
                    raise RuntimeError(f"server exited before ready ({proc.returncode})")
                try:
                    with socket.create_connection((LOCAL, port), timeout=0.15):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("server not listening on requested port")
                    time.sleep(0.015)
            yield wire
            check(proc.poll() is None, f"server exited unexpectedly ({proc.returncode})")
        except Exception as exc:
            # Report failures, but not unrelated timestamps or generated server identities.
            log.seek(0)
            lines = log.read()[-4000:].decode("utf-8", "replace").splitlines()
            diagnostic = "\n".join(line for line in lines if "[INF]" not in line and "[WRN]" not in line)
            if not diagnostic:
                raise
            raise RuntimeError(f"{exc}\nserver log: {diagnostic[-750:]}") from exc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise RuntimeError("server did not stop after SIGTERM")
