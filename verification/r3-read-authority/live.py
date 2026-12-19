#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Observe INFO eligibility through loss of progress and orderly resumption."""
import argparse
from contextlib import contextmanager, ExitStack
import http.client
import json
import os
from pathlib import Path
import platform
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

from oracle import HERE, digest, prepare, require, write

sys.path.insert(0, str(HERE.parent / "go-r3-failover"))
from lab import Group, NODES, configs

METHODS = ("stream", "consumer")


def wait_until(t):
    time.sleep(max(0, t - time.monotonic()))


def monitors(root, ports):
    result = {}
    with ExitStack() as stack:
        for n in NODES:
            s = stack.enter_context(socket.socket())
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            require(port not in ports, "monitor and service ports coincide")
            with (root / n / "server.conf").open("a") as f:
                print(f'http: "127.0.0.1:{port}"', file=f)
            result[n] = port
    return result


class Trial(Group):
    @contextmanager
    def sessions(self, name="client"):
        with (self.out / (name + ".log")).open("xb") as log:
            p = subprocess.Popen(self.sdk, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=log, cwd=self.root, env=self.env, bufsize=0)
            try:
                self.client = p
                yield
                p.stdin.close()
                require(p.wait(timeout=8) == 0, "SDK exit")
            finally:
                p.stdin.close()
                if p.poll() is None:
                    p.kill()
                    p.wait(timeout=5)
                p.stdout.close()

    def call(self, stage, node, method, limit=4500):
        self.alive()
        p = self.client
        start = time.monotonic_ns()
        p.stdin.write(f"{node} {method} {limit}\n".encode())
        require(select.select([p.stdout], [], [], 25)[0], "SDK stalled")
        line = p.stdout.readline()
        require(line, f"SDK exit {p.poll()}, see client.log")
        data = json.loads(line)
        self.record("sdk", stage=stage, start=start, **data)
        require((data["method"], data["node"]) == (method, node), "unexpected SDK reply")
        if method in METHODS:
            require(data["sent"] == 1, "expected exactly one request")
        if stage != "alone":
            require("error" not in data, f"{stage} {node} {method}: {data.get('error')}")
        return data["info"]

    def monitor(self, stage, node):
        if not self.http:
            return
        client = http.client.HTTPConnection("127.0.0.1", self.http[node], timeout=2)
        try:
            start = time.monotonic_ns()
            client.request("GET", "/raftz?acc=%24G")
            r = client.getresponse()
            body = r.read()
            require(r.status == 200, f"raftz {r.status}: {body[:200]}")
            self.record("raftz", stage=stage, node=node, start=start, groups=json.loads(body)["$G"])
        finally:
            client.close()

    @contextmanager
    def pause(self, names):
        suspended = []
        try:
            for n in names:
                p = self.procs[n]
                self.record("signal", name=n, pid=p.pid, signal="SIGSTOP")
                p.send_signal(signal.SIGSTOP)
                suspended.append(n)
            deadline = time.monotonic() + 3
            for n in suspended:
                p = self.procs[n]
                while time.monotonic() < deadline:
                    pid, status = os.waitpid(p.pid, os.WUNTRACED | os.WNOHANG)
                    if pid:
                        require(os.WIFSTOPPED(status) and os.WSTOPSIG(status) == signal.SIGSTOP,
                                f"expected {n} to stop, status {status}")
                        self.record("stopped", name=n, pid=pid)
                        break
                    time.sleep(.01)
                else:
                    raise RuntimeError(f"{n} did not pause")
            self.record("begin", paused=suspended)
            yield time.monotonic()
        finally:
            self.record("end", paused=suspended)
            for n in suspended:
                p = self.procs[n]
                p.send_signal(signal.SIGCONT)
                self.record("signal", name=n, pid=p.pid, signal="SIGCONT")

    @contextmanager
    def offline(self, primary):
        self.stop([primary], "cold")
        self.record("begin", paused=[primary])
        yield time.monotonic()
        self.record("end", paused=[primary])
        self.start(primary, "rejoin")

    def observe(self, scenario, offset):
        self.call("init", "A", "setup")
        time.sleep(2 + offset)
        leaders = {m: self.call("observe", "A", m)["cluster"]["leader"] for m in METHODS}
        require(all(n in NODES and len(n) == 1 for n in leaders.values()), "missing leader")
        primary = leaders["consumer" if scenario == "consumer" else "stream"]
        others = [n for n in NODES if n != primary]
        self.record("chosen", scenario=scenario, leaders=leaders, primary=primary, offset=offset)
        for n in NODES:
            self.monitor("before", n)
            for m in METHODS:
                self.call("before", n, m)
        if scenario in ("resume", "cold"):
            # No request goes to the paused leader until after a full recovery interval.
            with (self.offline(primary) if scenario == "cold" else self.pause([primary])) as at:
                wait_until(at + 24)
                self.monitor("elected", others[0])
                for m in METHODS:
                    self.call("elected", others[0], m)
                self.call("advance", others[0], "advance")
                for m in METHODS:
                    self.call("advanced", others[0], m)
        else:
            with self.pause(others) as at:
                # Each instant is an independent observation, never replaced after a failure.
                if self.http:
                    for second in range(25):
                        wait_until(at + second + .10)
                        self.monitor("alone", primary)
                        for m in METHODS:
                            self.call("alone", primary, m, 400)
                        self.monitor("after-pair", primary)
                else:
                    for second in (0, 8, 16, 24):
                        wait_until(at + second + .10)
                        for m in METHODS:
                            self.call("alone", primary, m)
                self.call("burst-alone", primary, "burst")
                self.monitor("end", primary)
        time.sleep(18)

    def recovered(self):
        for n in NODES:
            self.monitor("after", n)
            for m in METHODS:
                self.call("after", n, m)

    def execute(self, scenario, offset):
        try:
            self.start_all("start")
            self.disks("before")
            with self.sessions():
                self.observe(scenario, offset)
                if scenario != "cold":
                    self.recovered()
            if scenario == "cold":
                # New client connections for the cold phase are intentional.
                with self.sessions("cold-client"):
                    self.recovered()
            self.disks("after")
        finally:
            self.stop(list(self.procs), "cleanup")


def trial(out, server, client, oracle, scenario, offset):
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="info-") as td:
        root = Path(td).resolve()
        (root / "home").mkdir(mode=0o700)
        ports = configs(root)
        http = monitors(root, ports) if oracle else {}
        write(out / "configs.json", {n: (root / n / "server.conf").read_text() for n in NODES})
        with (out / "events.jsonl").open("x") as log:
            t = Trial(root, out, server, client, ports, log)
            t.sdk = [str(client), *map(str, ports[:3])]
            t.http = http
            t.execute(scenario, offset)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path)
    parser.add_argument("rust", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--runs", type=int, default=1)
    a = parser.parse_args()
    require(platform.system() == "Linux" and os.getuid() != 0, "disposable unprivileged Linux only")
    require(1 <= a.runs <= 10, "expected 1..10 independent runs")
    os.umask(0o077)
    out = a.out.resolve()
    out.mkdir(mode=0o700, parents=True)
    write(out / "runs.json", a.runs)
    prepare(a.oracle, out, live=True)
    paths = {"go": out / "go-server", "rust": a.rust.resolve(strict=True)}
    write(out / "builds.json", {k: digest(v) for k, v in dict(paths, client=out / "client").items()})
    errors = []
    for run in range(a.runs):
        for kind in (*METHODS, "resume", "cold"):
            for name, server in paths.items():
                key = f"{run+1}-{name}-{kind}"
                print("START", key, flush=True)
                try:
                    trial(out / key, server, out / "client", name == "go", kind, (run * 3) % 10)
                except Exception as exc:
                    print("FAIL", key, repr(exc), file=sys.stderr, flush=True)
                    errors.append((key, str(exc)))
    write(out / "errors.json", errors)
    require(not errors, str(errors))
    from score import score
    write(out / "scores.json", score(out))


if __name__ == "__main__":
    main()
