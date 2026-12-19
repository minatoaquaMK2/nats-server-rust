#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""One lab guest. Fixed fixture operations over its private serial port, no network API."""
import base64
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import tty
import traceback
import zlib

FILES = {"server.conf", "server.conf.r3.json", "server.conf.r3.seed", "cert.pem",
         "key.pem", "ca.pem", "server.conf.r3.seed.init"}
PROGRAMS = {"go", "previous", "candidate"}


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def inventory(root):
    return {str(p.relative_to(root)): [p.stat().st_ino, p.stat().st_mode,
            digest(p) if p.is_file() else "directory"] for p in root.rglob("*")}


def text(*args):
    return subprocess.check_output(args, text=True, timeout=5).strip()


def packed(raw):
    return base64.b64encode(zlib.compress(raw, 1)).decode()


@contextmanager
def occupied(address):
    with socket.socket() as held:
        # Match the listener's normal TIME_WAIT policy between scenarios.
        # An active listener still excludes every other binder here.
        held.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        held.bind(address)
        held.listen(1)
        yield


class Voter:
    def __init__(self, number):
        self.number = number
        self.home = Path.home()
        assert self.home == Path(f"/home/node-{number}") and 1 <= number <= 3
        assert os.geteuid() == 1100 + number * 101 and os.getegid() == os.geteuid()
        self.addr = f"10.77.0.{11 * number}"
        self.folder = self.child = self.log = None
        self.boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()

    def alive(self):
        return self.child is not None and self.child.poll() is None

    def release(self):
        if self.alive():
            self.child.kill()
            self.child.wait(timeout=5)
        if self.log:
            self.log.close()
        if self.folder:
            self.folder.cleanup()
        self.folder = self.child = self.log = None

    def status(self):
        return dict(pid=self.child.pid if self.child else None,
                    rc=self.child.poll() if self.child else None,
                    boot=self.boot, address=self.addr,
                    sockets=text("ss", "-H", "-4ntlp") + "\n" + text("ss", "-H", "-4ntp"))

    def contents(self):
        assert self.log and os.fstat(self.log.fileno()).st_size <= 4 * 1024 * 1024
        return os.pread(self.log.fileno(), 4 * 1024 * 1024, 0)

    def invalid_disk(self, fault, serve):
        # Only closed stores created by this worker. Keep the original inode
        # outside the store during each check. Never give the test an arbitrary path.
        assert self.folder and self.child and self.child.poll() is not None
        source = {"missing-image": self.store / "raft.full",
                  "checksum": self.store / "raft.full",
                  "missing-identity": self.store / ".nats-r3",
                  "missing-marker": self.root / "server.conf.r3.seed.used",
                  "replacement": self.store}[fault]
        before = inventory(self.root)
        with tempfile.TemporaryDirectory(dir=self.home) as private:
            saved = Path(private) / "original"
            source.rename(saved)
            try:
                if fault == "checksum":
                    data = bytearray(saved.read_bytes())
                    data[-1] ^= 1
                    source.write_bytes(data)
                if fault == "replacement":
                    shutil.copytree(saved, source)
                result = self.command("validate", {"trace": True, "serve": serve})
            finally:
                if source.exists():
                    if source == self.store:
                        shutil.rmtree(source)
                    else:
                        source.unlink()
                saved.rename(source)
        assert before == inventory(self.root)
        return result

    def command(self, action, args):
        if action == "hello":
            return dict(boot=self.boot, uname=list(os.uname()), uid=os.getuid(),
                        gid=os.getgid(), home=str(self.home), ip=self.addr,
                        interfaces=json.loads(text("ip", "-j", "-4", "addr")),
                        routes=json.loads(text("ip", "-j", "-4", "route")),
                        volume=text("df", "-T", str(self.home)),
                        device=text("findmnt", "-no", "SOURCE,FSTYPE", "-T", str(self.home)),
                        worker=digest(Path(__file__)), random=text("cat",
                            "/proc/sys/kernel/random/entropy_avail"))
        if action == "new":
            assert not self.alive() and args["program"] in PROGRAMS
            self.release()
            self.folder = tempfile.TemporaryDirectory(dir=self.home, prefix="r3-")
            self.root = Path(self.folder.name)
            self.store = self.root / "store"
            self.store.mkdir(mode=0o700)
            program = Path("/share") / args["program"]
            binary = self.root / "nats-server"
            shutil.copyfile(program, binary)
            binary.chmod(0o700)
            self.cmd = [str(binary), "-c", str(self.root / "server.conf")]
            self.log = tempfile.TemporaryFile(dir=self.root)
            return dict(directory=str(self.root), sha256=digest(binary), argv=self.cmd,
                        store=self.store.stat().st_ino, program=args["program"])
        if action == "files":
            assert not self.alive() and set(args) <= FILES
            for key, data in args.items():
                path = self.root / key
                if data is None:
                    path.unlink()
                else:
                    assert isinstance(data, str) and len(data) < 32768
                    path.write_text(data)
                    path.chmod(0o600)
            return {}
        if action == "invalid-disk":
            return self.invalid_disk(args["fault"], args["serve"])
        if action == "occupied":
            # Reserve exactly one local test port. Both listener reservations
            # must precede the first durable claim.
            port = args["port"]
            assert port in (4222, 6222)
            with occupied((self.addr, port)):
                return self.command("validate", {"trace": True, "serve": True})
        if action == "validate":
            assert not self.alive()
            before = inventory(self.root)
            with tempfile.TemporaryDirectory(dir=self.home) as tmp:
                trace = Path(tmp) / "validation.trace"
                opts = (["strace", "-f", "-qq", "-o", str(trace),
                         "-e", "trace=%file,bind,connect,listen,ftruncate,fsync,fdatasync"]
                        if args.get("trace") else [])
                mode = [] if args.get("serve") else ["-t"]
                result = subprocess.run(opts + self.cmd + mode, cwd=self.root,
                                        capture_output=True, timeout=12)
                out = result.stdout + result.stderr
                return dict(rc=result.returncode, unchanged=before == inventory(self.root),
                            output=out.decode(errors="replace")[-1200:],
                            trace=packed(trace.read_bytes()) if opts else None)
        if action == "start":
            assert not self.alive()
            self.child = subprocess.Popen(self.cmd, cwd=self.root, stdin=subprocess.DEVNULL,
                                          stdout=self.log, stderr=subprocess.STDOUT)
            return dict(pid=self.child.pid, boot=self.boot, argv=self.cmd,
                        exe=digest(self.root / "nats-server"), store=self.store.stat().st_ino)
        if action in ("kill", "stop"):
            assert self.alive()
            self.child.send_signal(signal.SIGKILL if action == "kill" else signal.SIGTERM)
            rc = self.child.wait(timeout=7)
            return dict(pid=self.child.pid, rc=rc, boot=self.boot, state=self.status())
        if action == "status":
            return self.status()
        if action == "logs":
            return packed(self.contents())
        if action == "image":
            raw = (self.store / "raft.full").read_bytes()
            assert len(raw) <= 16 * 1024 * 1024 + 40
            assert not list(self.store.rglob("jetstream-rust"))
            return dict(payload=packed(raw), sha256=hashlib.sha256(raw).hexdigest())
        if action in ("release", "halt", "refresh"):
            self.release()
            if action == "halt":
                (self.home / "halt").touch()
            return {}
        raise ValueError("unknown lab request")


def main():
    if not __debug__ or sys.platform != "linux":
        raise SystemExit(77)
    os.umask(0o077)
    lab = Voter(int(sys.argv[1]))
    with open("/dev/hvc1", "r+b", buffering=0) as port:
        tty.setraw(port.fileno())
        reader = open(port.fileno(), "rb", closefd=False)
        sequence, pending, offset = 0, b"", 0
        try:
            while True:
                line = reader.readline(128 * 1024)
                if not line:
                    break
                if not line.startswith(b'{"seq":'):
                    continue
                req = {}
                try:
                    req = json.loads(line)
                    if req["action"] == "next":
                        assert pending and req["seq"] == sequence and req["offset"] == offset
                    else:
                        sequence = req["seq"]
                        value = lab.command(req["action"], req.get("args", {}))
                        pending = json.dumps(value, separators=(",", ":")).encode()
                        offset = 0
                    # Keep one small fragment outstanding on virtio-console.
                    part = pending[offset:offset+1200]
                    reply = dict(seq=sequence, total=len(pending), offset=offset,
                                 chunk=base64.b64encode(part).decode())
                    offset += len(part)
                    if offset == len(pending):
                        pending = b""
                except Exception:
                    reply = dict(error=traceback.format_exc(limit=3))
                frame = (json.dumps(reply, separators=(",", ":")) + "\n").encode()
                pos = 0
                while pos < len(frame):
                    pos += port.write(frame[pos:pos+2048])
                if req.get("action") in ("halt", "refresh"):
                    break
        finally:
            lab.release()


if __name__ == "__main__":
    main()
