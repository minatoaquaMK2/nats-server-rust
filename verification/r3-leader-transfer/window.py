#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Normal SDK calls during the handoff, failed handoff and pre-enrollment SIGTERM."""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "go-r3-failover"))
from audit import proof
from lab import Group, NODES, configs, events
from compare import PIN, SDK, VERSION, check
from run import digest, write
from verify import check_source, prepare


def wait_log(group, name, token):
    until = time.monotonic() + 5
    log = group.out / f"start-{name}.log"
    while token not in log.read_text():
        group.alive()
        check(time.monotonic() < until, f"{name} missing {token}")
        time.sleep(0.001)
    return log


def stop(group, name, ports, during=None):
    p = group.procs[name]
    group.alive()
    group.record("signal", name=name, pid=p.pid, signal="SIGTERM")
    start = time.monotonic_ns()
    p.terminate()
    if during:
        wait_log(group, name, "Initiating Shutdown...")
        during()
    code = p.wait(timeout=max(0.0, 8 - (time.monotonic_ns() - start) / 1e9))
    elapsed_ms = (time.monotonic_ns() - start) / 1e6
    group.record("exit", name=name, pid=p.pid, code=code, elapsed_ms=elapsed_ms)
    del group.procs[name]
    check(code == 0 and elapsed_ms < 8000, "shutdown exceeded budget or failed")
    for i in (NODES.index(name), NODES.index(name) + 3):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", ports[i]))
            s.listen()
            group.record("rebound", pid=p.pid, name=name, port=ports[i])
    log = (group.out / f"start-{name}.log").read_text()
    check("Server Exiting.." in log and log.count("Initiating Shutdown...") == 1, "incomplete shutdown")
    print(f"{name} exit {elapsed_ms:.3f} ms, released both ports", flush=True)
    return log


def sdk(group, ports, mode, client, record):
    rows = events(client.stdout, record, time.monotonic() + 30)

    def event(kind):
        row = next(rows, {})
        check(row.get("event") == kind, f"missing {kind}, see {group.out}")
        return row

    def release(phase):
        group.record("release", phase=phase)
        client.stdin.write((phase + "\n").encode())
        client.stdin.flush()

    ready = event("ready")
    cluster = ready["view"]["cluster"]
    old = cluster["leader"]
    peers = sorted(set(NODES) - {old})
    check(ready["pid"] == client.pid and len(peers) == 2 and
          sorted(r["name"] for r in cluster["replicas"] if r["current"]) == peers, "three current voters")
    if mode in ("bounded", "stalled"):
        peer = group.procs[peers[1]]
        if mode == "bounded":
            follower = stop(group, peers[1], ports)
            check("R3 leader transfer" not in follower, "follower attempted a transfer")
        else:
            group.record("pause", name=peers[1], pid=peer.pid)
            peer.send_signal(signal.SIGSTOP)
        try:
            if mode == "stalled":
                limit = time.monotonic() + 2
                while True:
                    status = Path(f"/proc/{peer.pid}/status").read_text().splitlines()
                    if any(s.startswith("State:") and s.split()[1] == "T" for s in status):
                        break
                    check(time.monotonic() < limit, "follower did not pause")
                    time.sleep(0.005)
                group.record("paused", name=peers[1], pid=peer.pid)
            release("bounded")
            view = event("remaining")["read"]["Info"]["cluster"]
            check(view["leader"] == old and [i["name"] for i in view["replicas"] if i.get("current")] == peers[:1],
                  "missing two-voter precondition")
            log = stop(group, old, ports)
            check(log.count("R3 leader transfer incomplete") == 1 and "leader transfer completed" not in log,
                  "missing failed handoff")
        finally:
            if mode == "stalled":
                peer.send_signal(signal.SIGCONT)
                group.record("resume", name=peers[1], pid=peer.pid)
    else:
        pid = group.procs[old].pid
        log = stop(group, old, ports, lambda: release(mode))
        calls = event("during")["calls"]
        check([r["API"] for r in sorted(calls, key=lambda r: r["Name"])] == ["StreamInfo", "Publish"] and
              sorted(r["Name"] for r in calls) == peers, "expected one SDK request from each survivor")
        check(all(not r["Error"] for r in calls), str([(r["API"], r["Error"]) for r in calls]))
        check(log.count("R3 leader transfer completed") == 1 and "transfer incomplete" not in log,
              "missing pre-exit handoff")
        release("exited")
        after = event("after")["read"]["Info"]
        detail = proof(log, pid, old, after["cluster"]["leader"])
        check(all(detail["start"] <= r["Start"] < detail["confirmed"] and r["Start"] < r["End"]
                  for r in calls), "both SDK calls must start after SIGTERM handling and before transfer completes")
        print("SDK start offsets (ms)", {r["API"]: (r["Start"] - detail["start"]) / 1e6 for r in calls},
              "handoff (ms)", detail["transfer_ms"], flush=True)
        ack = next(r["Ack"] for r in calls if r["API"] == "Publish")
        info = next(r["Info"] for r in calls if r["API"] == "StreamInfo")
        check(ack["stream"] == "WINDOW" and ack["seq"] == 1 and not ack.get("duplicate") and
              info["created"] == after["created"] == ready["view"]["created"] and
              info["state"]["messages"] in (0, 1) and after["state"]["messages"] == 1 and
              after["state"]["last_seq"] == 1 and after["cluster"]["leader"] in peers, "bad live read/write")
    check(next(rows, None) is None and client.wait(timeout=5) == 0, "SDK failed or extra event")


def run(server, probe, out, mode):
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="r3-window-") as name, (out / "processes.ndjson").open("x") as log:
        root = Path(name).resolve()
        (root / "home").mkdir(mode=0o700)
        ports = configs(root)
        write(out / "config.json", {n: (root / n / "server.conf").read_text() for n in NODES})
        group = Group(root, out, server, probe, ports, log)
        try:
            if mode == "enrollment":
                group.start("A", "start")
                wait_log(group, "A", "Core server is ready")
                check("R3 leader transfer" not in stop(group, "A", ports), "attempt during enrollment")
            else:
                group.start_all("start")
                with (out / "sdk.ndjson").open("xb") as record, (out / "sdk.stderr").open("xb") as err:
                    with subprocess.Popen(group.client_args, cwd=root, stdout=subprocess.PIPE,
                                          stdin=subprocess.PIPE, stderr=err, env=group.env) as p:
                        try:
                            sdk(group, ports, mode, p, record)
                        finally:
                            p.stdin.close()
                            if p.poll() is None:
                                p.terminate()
                    check(not err.tell(), "unexpected SDK stderr")
        finally:
            group.stop(list(group.procs), "cleanup")
    print(f"PASS {mode}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("oracle", type=Path)
    ap.add_argument("rust", type=Path)
    ap.add_argument("output", type=Path)
    cases = ["enrollment", "bounded", "stalled", "overlap"]
    ap.add_argument("--cases", nargs="+", choices=cases, default=cases)
    args = ap.parse_args()
    check(sys.platform == "linux" and os.getuid() != 0, "BLOCKED: requires unprivileged Linux")
    os.umask(0o077)
    root, server, out = args.oracle.resolve(strict=True), args.rust.resolve(strict=True), args.output.resolve()
    check(not out.is_relative_to(root) and not out.is_relative_to(HERE.parents[1]), "use fresh external evidence")
    check_source(root)
    out.mkdir(parents=True, mode=0o700)
    env = prepare(root, out, False)
    with tempfile.TemporaryDirectory(prefix="window-sdk-") as scratch:
        probe = Path(scratch) / "sdk"
        source = HERE / "window.go"
        subprocess.run(["go", "vet", "-mod=readonly", source], cwd=root, env=env, check=True, timeout=120)
        subprocess.run(["go", "build", "-mod=readonly", "-buildvcs=false", "-trimpath", "-o", probe, source],
                       cwd=root, env=env, check=True, timeout=120)
        version = subprocess.check_output(["go", "version", "-m", probe], env=env, text=True)
        (out / "version.txt").write_text(version)
        check(["dep", SDK, VERSION, PIN] in [line.split() for line in version.splitlines()], "expected SDK pin")
        write(out / "binaries.json", {"server": digest(server), "client": digest(probe)})
        for case in args.cases:
            run(server, probe, out / case, case)
    check_source(root)


if __name__ == "__main__":
    main()
