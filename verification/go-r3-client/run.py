#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline nats.go smoke test on two fresh, ordinary, same-host Linux R3 groups."""
import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
PINS = {
    "go.mod": "865d16b82182bd7c2afc011252ede4e1abb3ace04a4ad53a890d8f5644dcaf1f",
    "go.sum": "8d092a3690036033e52c1fd2eef151e66d76203aad78bc6279982e066d6a1d9c",
}
SDK = "github.com/nats-io/nats.go"
VERSION = "v1.55.0"


def digest(f):
    return sha256(f.read_bytes()).hexdigest()


def write(p, data):
    p.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def configs(root):
    with ExitStack() as stack:
        leases = [stack.enter_context(socket.socket()) for _ in range(6)]
        for sock in leases:
            sock.bind(("127.0.0.1", 0))
        ports = [s.getsockname()[1] for s in leases]
        for i, name in enumerate("ABC"):
            node = root / name
            node.mkdir(mode=0o700)
            routes = [f"nats-route://127.0.0.1:{p}" for j, p in enumerate(ports[3:]) if j != i]
            (node / "server.conf").write_text(
                f'server_name: {name}\nhost: "127.0.0.1"\nport: {ports[i]}\n'
                'jetstream { store_dir: "store" }\ncluster {\n  name: triple\n'
                f'  listen: "127.0.0.1:{ports[i+3]}"\n  routes: {json.dumps(routes)}\n'
                '  pool_size: -1\n  compression: off\n}\n')
    return ports


def phase(label, root, outputs, server, client, ports):
    env = {"HOME": str(root / "home"), "PATH": os.environ["PATH"], "LANG": "C"}
    args = [str(server), "-c", "server.conf"]
    command = [str(client), "-phase", label, "-port", str(ports[0]), "-state", str(outputs / "before.json")]
    rows = []
    with ExitStack() as stack:
        procs = []
        try:
            for name in "ABC":
                out = stack.enter_context((outputs / f"{label}-{name}.log").open("xb"))
                proc = subprocess.Popen(args, cwd=root / name, env=env, stdout=out, stderr=subprocess.STDOUT)
                procs.append(proc)
                rows.append({"server": name, "pid": proc.pid, "argv": args})
            # No protocol probes. Allow the normal fixed group time to elect.
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline:
                if any(p.poll() is not None for p in procs):
                    raise RuntimeError(f"{label}: a voter stopped during startup")
                time.sleep(0.1)
            with (outputs / f"{label}.ndjson").open("xb") as out, (outputs / f"{label}.stderr").open("xb") as log:
                subprocess.run(command, cwd=root, env=env, stdout=out, stderr=log, timeout=150, check=True)
            if any(p.poll() is not None for p in procs):
                raise RuntimeError(f"{label}: a voter stopped during the client run")
        finally:
            for p in procs:
                if p.poll() is None:
                    p.terminate()
            for p, row in zip(procs, rows):
                try:
                    row["exit"] = p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    p.kill()
                    row["forced"] = True
                    row["exit"] = p.wait(timeout=5)
            write(outputs / f"{label}-processes.json", {"voters": rows, "client": command})
        if len(rows) != 3 or any(r["exit"] != 0 or r.get("forced") for r in rows):
            raise RuntimeError(f"{label}: expected three clean shutdowns")


def cluster(out, server, client):
    with tempfile.TemporaryDirectory(prefix="go-r3-") as temp:
        root = Path(temp).resolve()
        (root / "home").mkdir(mode=0o700)
        ports = configs(root)
        write(out / "config.json", {k: (root / k / "server.conf").read_text() for k in "ABC"})
        phase("before", root, out, server, client, ports)
        disks = [(root / n / "store").stat() for n in "ABC"]
        ids = [(st.st_dev, st.st_ino) for st in disks]
        if len(set(ids)) != 3:
            raise RuntimeError("expected three independent store directories")
        phase("resume", root, out, server, client, ports)
        for name, previous in zip("ABC", disks):
            if not os.path.samestat(previous, (root / name / "store").stat()):
                raise RuntimeError("cold restart replaced a store directory")
        write(out / "stores.json", dict(zip("ABC", ids)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path, help="unmodified Go server source at the pinned commit")
    parser.add_argument("out", type=Path, help="new results directory")
    parser.add_argument("--rust", type=Path, help="ordinary Rust server, required for both live runs")
    opts = parser.parse_args()
    os.umask(0o077)
    root = opts.oracle.resolve(strict=True)
    out = opts.out.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    status = {k: {"status": "NOT_RUN"} for k in ("go", "rust")}
    for name in status:
        (out / name).mkdir(mode=0o700)

    def record():
        for k, state in status.items():
            write(out / k / "status.json", state)
        write(out / "summary.json", status)

    def blocked(why):
        for row in status.values():
            row.update(status="BLOCKED", reason=why, broker_started=False)
        record()
        print(f"BLOCKED {why}")
        return 2

    for f, wanted in PINS.items():
        if digest(root / f) != wanted:
            return blocked(f"unexpected {f} at the supplied oracle")
    env = dict(os.environ, GOPROXY="off", GOWORK="off", GOENV="off", GOFLAGS="", CGO_ENABLED="0",
               GONOPROXY="none", GOPRIVATE="", GOVCS="*:off")
    client = out / "client"
    build = ["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-o"]
    cmd = [*build, str(client), str(HERE / "client.go"), str(HERE / "positions.go")]
    write(out / "build.json", {"cmd": cmd, "sdk": SDK, "version": VERSION,
          "GOPROXY": "off", "go_files": {f.name: digest(f) for f in sorted(HERE.glob("*.go"))}})
    with (out / "build.log").open("xb") as log:
        result = subprocess.run(cmd, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=300)
    (out / "build.rc").write_text(str(result.returncode) + "\n")
    if result.returncode:
        return blocked(f"offline {SDK}@{VERSION} build failed with exit {result.returncode}, see build.log")
    version = subprocess.check_output(["go", "version", "-m", client], cwd=root, env=env, text=True)
    (out / "client.version").write_text(version)
    if f"\tdep\t{SDK}\t{VERSION}\t" not in version:
        return blocked("client build does not identify the pinned nats.go dependency")
    if platform.system() != "Linux" or os.getuid() == 0 or not opts.rust:
        return blocked("live R3 comparison requires unprivileged Linux and --rust")
    rust = opts.rust.resolve(strict=True)
    go = out / "go-server"
    with (out / "go-build.log").open("xb") as log:
        chk = subprocess.run([*build, go, "."], cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT, timeout=360)
    if chk.returncode:
        return blocked("Go reference build failed, see go-build.log")
    record()
    for key, exe in (("go", go), ("rust", rust)):
        status[key].update(status="RUNNING", sha256=digest(exe), client_sha256=digest(client))
        record()
        try:
            cluster(out / key, exe, client)
        except Exception as exc:
            status[key].update(status="FAILED", reason=str(exc))
            record()
            raise
        status[key].update(status="PASS")
        record()
        print(f"PASS {key} independent cursors and cold resume")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
