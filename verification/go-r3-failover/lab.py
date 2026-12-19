# SPDX-License-Identifier: Apache-2.0
"""Linux process lifecycle and local socket observations for the nats.go test."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import selectors
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
LEGACY = HERE.parent / "go-r3-client"
sys.path.insert(0, str(LEGACY))

from run import configs, write
from compare import check

NODES = "ABC"
STAGES = ("initial", "before", "elected", "advanced", "joined", "final")


class SDKFailure(RuntimeError):
    """The SDK failed or an API observation violated the scenario."""


class NoMonitor(RuntimeError):
    """The host cannot supply the required local socket evidence."""


def tcp_endpoint(addr):
    host, raw = addr.rsplit(":", 1)
    port = int(raw)
    check(host == "127.0.0.1" and 1024 <= port <= 65535, f"not a loopback test address: {addr}")
    ip = int.from_bytes(bytes([127, 0, 0, 1]), byteorder=sys.byteorder)
    return f"{ip:08X}:{port:04X}"


def socket_row(lines, src, dst):
    local, remote = tcp_endpoint(src), tcp_endpoint(dst)
    rows = [line.strip().split() for line in lines if line.split()[1:4] == [local, remote, "01"]]
    check(len(rows) == 1, f"expected one ESTABLISHED record for {src} -> {dst}")
    fields = rows[0]
    check(int(fields[7]) == os.getuid() and int(fields[9]) > 0, "missing owned TCP inode")
    return {"local": fields[1], "remote": fields[2], "state": fields[3],
            "uid": int(fields[7]), "inode": int(fields[9])}


def owner(pid, row):
    # Match only the two ends of the test client's exact loopback connection.
    fds = []
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            if os.readlink(fd) == f"socket:[{row['inode']}]":
                fds.append(int(fd.name))
        except FileNotFoundError:
            continue
    check(len(fds) == 1, f"socket inode {row['inode']} not uniquely owned by test PID {pid}")
    return dict(row, pid=pid, fd=fds[0])


def sockets(client, server, identity):
    try:
        rows = Path(f"/proc/{client.pid}/net/tcp").read_text().splitlines()
        a, b = identity["Local"], identity["Remote"]
        return [owner(client.pid, socket_row(rows, a, b)), owner(server.pid, socket_row(rows, b, a))]
    except (PermissionError, FileNotFoundError) as exc:
        raise NoMonitor(f"Linux procfs access is required for these two test processes: {exc}") from exc


def events(pipe, log, deadline):
    # os.read and a private buffer avoid a buffered readline hiding later messages.
    pending = b""
    with selectors.DefaultSelector() as selector:
        selector.register(pipe, selectors.EVENT_READ)
        while True:
            left = deadline - time.monotonic()
            if left <= 0 or not selector.select(left):
                raise TimeoutError("local client deadline")
            data = os.read(pipe.fileno(), 65536)
            if not data:
                check(not pending, "partial SDK record")
                return
            log.write(data)
            log.flush()
            pending += data
            while b"\n" in pending:
                line, pending = pending.split(b"\n", 1)
                yield json.loads(line)


def store_ids(root):
    ids = {}
    for name in NODES:
        s = (root / name / "store").stat()
        ids[name] = [s.st_dev, s.st_ino]
    return ids


class Group:
    def __init__(self, root, out, server, client, port_list, journal):
        self.root, self.out, self.journal = root, out, journal
        self.argv = [str(server), "-c", "server.conf"]
        self.ports = dict(zip(NODES, port_list[:3], strict=True))
        self.client_args = [str(client), "-ports", ",".join(map(str, port_list[:3]))]
        self.env = {"HOME": str(root / "home"), "PATH": os.environ["PATH"], "LANG": "C"}
        self.procs = {}
        self.old = self.new = self.identity = self.pair = self.stores = None

    def record(self, event, **data):
        record = dict(event=event, clock=time.monotonic_ns(), utc_ns=time.time_ns(), **data)
        self.journal.write(json.dumps(record, sort_keys=True) + "\n")
        self.journal.flush()

    def alive(self):
        for name, proc in self.procs.items():
            if proc.poll() is not None:
                raise RuntimeError(f"unexpected server exit {name} PID {proc.pid} code {proc.returncode}")
        return {name: proc.pid for name, proc in self.procs.items()}

    def start(self, name, phase):
        check(name not in self.procs, "server already running")
        node = self.root / name
        with (self.out / f"{phase}-{name}.log").open("xb") as log:
            p = subprocess.Popen(self.argv, cwd=node, stdout=log, stderr=subprocess.STDOUT,
                                 stdin=subprocess.DEVNULL, env=self.env)
        self.procs[name] = p
        self.record("start", phase=phase, name=name, pid=p.pid, argv=self.argv, cwd=str(node))

    def start_all(self, phase):
        for name in NODES:
            self.start(name, phase)
        # Same initial formation allowance as the original cold-restart test.
        until = time.monotonic() + 12
        while time.monotonic() < until:
            self.alive()
            time.sleep(0.1)

    def stop(self, names, reason):
        tracked = {name: self.procs[name] for name in names}
        for name, p in tracked.items():
            if p.poll() is None:
                self.record("signal", reason=reason, name=name, pid=p.pid, signal="SIGTERM")
                p.send_signal(signal.SIGTERM)
        errors = []
        for name, p in tracked.items():
            forced = False
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                # Teardown only. A forced stop always fails the run.
                forced = True
                p.kill()
                p.wait(timeout=5)
            self.record("exit", reason=reason, name=name, pid=p.pid, code=p.returncode, forced=forced)
            del self.procs[name]
            if forced or p.returncode != 0:
                errors.append((name, p.returncode, forced))
        check(not errors, f"unclean shutdown: {errors}")

    def disks(self, label):
        stores = store_ids(self.root)
        check(len({tuple(v) for v in stores.values()}) == 3, "three distinct store directories required")
        self.record("disks", stage=label, stores=stores)
        if self.stores is None:
            self.stores = stores
        check(self.stores == stores, f"{label}: store directory was replaced")

    def sample(self, p, stage, identity):
        name = identity["Server"]
        check(identity["Remote"] == f"127.0.0.1:{self.ports[name]}", "wrong connected port")
        check(identity["CID"] > 0 and identity["ID"] and all(identity[k] == 0 for k in
              ("Reconnects", "Disconnects", "Reconnected", "Closed", "AsyncErrors")), "client interrupted")
        check(p.poll() is None, "client exited at barrier")
        live = self.alive()
        pair = sockets(p, self.procs[name], identity)
        self.record("socket", stage=stage, connection=identity, sockets=pair, live=live)
        if self.identity is None:
            self.identity, self.pair = identity, pair
        check(self.identity == identity and self.pair == pair, f"{stage}: original TCP connection changed")

    def step(self, p, event):
        stage, ident = event["stage"], event["connection"]
        leader = event["view"]["Stream"]["cluster"]["leader"]
        self.sample(p, stage, ident)
        self.record("observe", stage=stage, leader=leader, positions=event["view"]["State"])
        if stage == "initial":
            self.old = leader
            check(self.old in self.procs and self.old != ident["Server"], "expected a live follower")
        elif stage == "before":
            check(leader == self.old and leader != ident["Server"], "stream leader moved before SIGTERM")
            self.disks("before")
            self.stop([leader], "leader")
            self.sample(p, "stopped", ident)
        elif stage in ("elected", "advanced"):
            check(leader != self.old and leader in self.procs and self.old not in self.procs,
                  "expected a different leader with the original process down")
            if stage == "elected":
                self.new = leader
            check(leader == self.new, "additional leader change during resumed consumption")
            if stage == "advanced":
                self.disks("restart")
                self.start(self.old, "return")
        elif stage in ("joined", "final"):
            check(set(self.procs) == set(NODES), "missing rejoined voter")
            self.disks(stage)
        self.record("release", stage=stage)
        p.stdin.write((stage + "\n").encode())
        p.stdin.flush()

    def client(self, pick, disk=False):
        mode = "disk" if disk else "session"
        cmd = self.client_args + (["-disk-read", self.old] if disk else ["-pick", str(pick)])
        stages = []
        done = False
        with ExitStack() as stack:
            log = stack.enter_context((self.out / f"{mode}.ndjson").open("xb"))
            err = stack.enter_context((self.out / f"{mode}.stderr").open("xb"))
            p = stack.enter_context(subprocess.Popen(cmd, cwd=self.root, env=self.env, stdin=subprocess.PIPE,
                                                    stdout=subprocess.PIPE, stderr=err))
            self.record("client", mode=mode, pid=p.pid, argv=cmd)
            try:
                for item in events(p.stdout, log, time.monotonic() + (65 if disk else 240)):
                    check(not done, "data after client completion")
                    kind = item["event"]
                    if kind == "failed":
                        raise SDKFailure(item["error"])
                    if kind == "barrier":
                        stages.append(item["stage"])
                        check(not disk and stages == list(STAGES[:len(stages)]), "out-of-order barrier")
                        self.step(p, item)
                    if kind == "done":
                        done = True
                p.wait(timeout=5)
                self.alive()
                if not done or p.returncode or (not disk and tuple(stages) != STAGES):
                    raise SDKFailure(f"client exit {p.returncode}, incomplete {mode}")
            finally:
                if p.poll() is None:
                    try:
                        p.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        p.terminate()
                        try:
                            p.wait(timeout=4)
                        except subprocess.TimeoutExpired:
                            p.kill()
                            p.wait(timeout=5)
                self.record("client-exit", mode=mode, pid=p.pid, code=p.returncode, complete=done)

    def run(self, pick):
        try:
            self.start_all("start")
            self.client(pick)
            # Only after the retained connection has completed do we stop all
            # processes and independently read the final state on the same stores.
            self.stop(NODES, "after-session")
            self.disks("cold")
            self.start_all("disk")
            self.client(pick, disk=True)
            self.disks("verified")
            self.stop(NODES, "complete")
        finally:
            if self.procs:
                self.stop(list(self.procs), "cleanup")
        return dict(old=self.old, new=self.new, retained=self.identity["Server"],
                    cid=self.identity["CID"], tcp_inodes=[v["inode"] for v in self.pair])


def run_group(out, server, client, pick):
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="sdk-leader-") as directory:
        root = Path(directory).resolve()
        (root / "home").mkdir(mode=0o700)
        ports = configs(root)
        write(out / "config.json", {n: (root / n / "server.conf").read_text() for n in NODES})
        with (out / "processes.ndjson").open("x") as journal:
            group = Group(root, out, server, client, ports, journal)
            result = group.run(pick)
        write(out / "session.json", result)
        return result
