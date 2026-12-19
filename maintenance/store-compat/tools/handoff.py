#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Bound offline handoff on newly generated disposable Linux stores only."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import sys
import subprocess

from read_stream import COMMIT, ORACLE_SHA, VERSION, manifest, save, sha
from compare import timestamp
from js_cases import (ARGS, acked, api, commit, create, delivery, durable, fetch, get,
                      put, state)
from wire import check, ports, run, same

ONE = b"one"
TWO = b"\0\xff\r\ntwo"
THIRD = b"NATS/1.0\r\nNats-Msg-Id: third\r\n\r\n"
STORE = "jetstream/$G/streams/CASE"
TRACE = "%file,%network,%process,fsync,fdatasync,ftruncate,fchmod,fchown,fallocate"


def command(cmd, folder, label, *, trace=False, error=None, env=None):
    if trace:
        cmd = ["strace", "-f", "-qq", "-s", "4096", "-e", "trace=" + TRACE,
               "-o", folder / (label + ".trace"), *cmd]
    p = subprocess.run(cmd, cwd=folder, stdin=subprocess.DEVNULL, capture_output=True,
                       timeout=30, env=env)
    save(folder / (label + ".json"), dict(command=list(map(str, cmd)), rc=p.returncode,
                                          stdout=p.stdout.decode(), stderr=p.stderr.decode()))
    if error is None:
        same(p.returncode, 0, p.stderr)
    else:
        check(p.returncode > 0 and error in p.stderr, (cmd, p.returncode, p.stderr))
        same(p.stdout, b"")
    return p.stdout


def inspect_copy(trace, bridge, source, files, dest):
    lines = trace.read_text().splitlines()
    opened = set()
    published = []
    execs = []
    for i, line in enumerate(lines):
        m = re.match(r"^(?:\d+\s+)?(\w+)\((.*)", line)
        check(m, line)
        call, args = m.groups()
        if call == "execve":
            execs.append(args.split('"')[1])
            continue
        if call == "renameat2" and '"' + dest.name + '"' in args:
            check("RENAME_NOREPLACE" in args and args.endswith("= 0"), line)
            published.append(i)
        check(call not in ("socket", "bind", "connect", "listen", "clone", "clone3"), line)
        if '"' + str(source) + '/' not in args and '"' + str(source) + '"' not in args:
            continue
        if call in ("open", "openat"):
            check("O_RDONLY" in args and not re.search(
                r"O_(?:WRONLY|RDWR|CREAT|TRUNC|TMPFILE|APPEND)", args), line)
            if re.search(r" = \d+$", args):
                opened.add(args.split('"')[1])
        else:
            check(call in {"stat", "lstat", "newfstatat", "statx", "readlink", "readlinkat",
                           "access", "faccessat", "faccessat2"}, line)
    same(execs, [str(bridge)], "only the Rust bridge may run")
    same({str(source / p) for p, attrs in files.items() if attrs["sha256"]} - opened,
         set(), "all source files read")
    same(len(published), 1, "one publication")
    for part in (lines[:published[0]], lines[published[0] + 1:]):
        check(any("fsync(" in line and line.endswith("= 0") for line in part), "sync missing")


def setup_records(c, consumer):
    create(c, storage="file")
    put(c, 1, ONE)
    put(c, 2, TWO, "events.b")
    if consumer:
        durable(c)
        acknowledge(c, 1, 1)
    return check_records(c, 2, consumer)


def acknowledge(c, seq, pending, third=THIRD):
    event = fetch(c)
    subject, body, hdr = [("events.a", ONE, b""), ("events.b", TWO, b""),
                          ("events.a", b"three", third)][seq - 1]
    delivery(event, seq=seq, delivered=seq, subject=subject, body=body,
             header=hdr, pending=pending)
    commit(c, event)
    acked(c, seq, pending)


def original(args, directory, consumer):
    root = directory / "store"
    root.mkdir()
    # One actual Go writer. A separate advisory lease on -sd cannot fence it.
    lease = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with run(args.oracle, args=ARGS, directory=directory) as server:
            c = server(no_responders=True)
            observed = setup_records(c, consumer)
        same(server.process.returncode, 0, "clean Go shutdown")
    finally:
        os.close(lease)
    save(directory / "go.json", observed)
    return root, observed


def check_records(c, count, consumer, third=THIRD):
    summary = state(c)
    same(summary, dict(first_seq=1, last_seq=count, messages=count, consumer_count=int(consumer)))
    info = api(c, "STREAM.INFO.CASE", "stream_info")
    summary["created"] = timestamp(info["created"])
    summary["bytes"] = info["state"]["bytes"]
    summary["subjects"] = info["state"]["num_subjects"]
    same(info["state"].get("num_deleted", 0), 0)
    same(info["config"]["subjects"], ["events.>"])
    same(info["config"]["storage"], "file")
    summary["times"] = []
    for seq, (subject, body, hdr) in enumerate([
            ("events.a", ONE, b""), ("events.b", TWO, b""),
            ("events.a", b"three", third), ("events.a", b"four", b"")], 1):
        if seq > count:
            break
        get(c, {"seq": seq}, seq, subject, body, hdr)
        m = api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", {"seq": seq})["message"]
        summary["times"].append(timestamp(m["time"]))
    same(summary["times"][0], timestamp(info["state"]["first_ts"]))
    same(summary["times"][-1], timestamp(info["state"]["last_ts"]))
    return summary


def binding(folder, root, identity, label="server"):
    config = folder / (label + ".conf")
    with config.open("x") as out:
        out.write('host: "127.0.0.1"\njetstream {\n')
        out.write('  store_dir: ' + json.dumps(str(root)) + '\n')
        out.write('  rust_handoff_id: ' + json.dumps(identity) + '\n}\n')
    return ["-c", config]


def refuse(args, folder, label, root, reason, *flags):
    if not flags:
        flags = ["-js", "-sd", root]
    command([args.server, "-a", "127.0.0.1", "-p", str(ports(1)[0]), *flags],
            folder, label, error=reason)


class KilledAfterAck(BaseException):
    """Skip the normal clean-exit check only after observing our own SIGKILL."""


def restart(args, folder, root, identity, original_state, consumer, third):
    flags = binding(folder, root, identity)
    before = manifest(root)
    refuse(args, folder, "missing-id", root, b"rust_handoff_id")
    other = "f" * 32 if identity != "f" * 32 else "e" * 32
    refuse(args, folder, "wrong-id", root, b"wrong store identity",
           *binding(folder, root, other, "wrong"))
    same(manifest(root), before)
    lost = folder / "lost"
    refuse(args, folder, "lost", lost, b"No such file",
           *binding(folder, lost, identity, "lost"))
    check(not lost.exists(), "lost store re-created")
    try:
        with run(args.server, directory=folder, args=flags) as server:
            c = server(no_responders=True)
            same(check_records(c, 2, consumer), original_state)
            if consumer:
                acked(c, 1, 1)
                acknowledge(c, 2, 0)
            refuse(args, folder, "second-writer", root, b"temporarily unavailable", *flags)
            command([args.bridge, "handback", "--stopped-copy", "--handoff-id", identity,
                     root, folder / "live-go"], folder, "live-handback",
                    error=b"temporarily unavailable")
            check(not (folder / "live-go").exists(), "exported live store")
            ack = put(c, 3, b"three", header=third)
            server.process.kill()
            same(server.process.wait(timeout=5), -signal.SIGKILL)
            raise KilledAfterAck
    except KilledAfterAck:
        pass
    with run(args.server, directory=folder, args=flags) as server:
        c = server(no_responders=True)
        cold = check_records(c, 3, consumer, third)
        if consumer:
            acked(c, 2, 1)
        same(cold["times"][:2], original_state["times"])
        retry = put(c, 3, b"three", header=third, duplicate=True) if third else None
        same(check_records(c, 3, consumer, third), cold)
    same(server.process.returncode, 0)
    with run(args.server, directory=folder, args=flags) as server:
        c = server(no_responders=True)
        same(check_records(c, 3, consumer, third), cold)
        if consumer:
            acked(c, 2, 1)
    same(server.process.returncode, 0)
    save(folder / "restart.json", dict(puback=ack, cold=cold, retry=retry))
    print("SIGKILL after", ack, "cold state", cold, "retry", retry, flush=True)
    return cold


def handback(args, folder, root, identity, cold, consumer, third):
    new = folder / "new-go"
    cmd = [args.bridge, "handback", "--stopped-copy", "--handoff-id", identity, root, new]
    before = manifest(root)
    save(folder / "rust-before.json", before)
    command(cmd, folder, "return", trace=True, env=dict(os.environ, TMPDIR=str(root)))
    inspect_copy(folder / "return.trace", args.bridge, root, before, new)
    command(cmd, folder, "no-return-clobber", error=b"already exists")
    flags = ["-js", "-sd", new]
    with run(args.oracle, args=flags, directory=folder) as server:
        c = server(no_responders=True)
        same(check_records(c, 3, consumer, third), cold)
        if third:
            put(c, 3, b"three", header=third, duplicate=True)
        if consumer:
            acked(c, 2, 1)
            acknowledge(c, 3, 0, third)
        put(c, 4, b"four")
    same(server.process.returncode, 0)
    with run(args.oracle, args=flags, directory=folder) as server:
        c = server(no_responders=True)
        check_records(c, 4, consumer, third)
        if consumer:
            acked(c, 3, 1)
    same(server.process.returncode, 0)
    after = manifest(root)
    save(folder / "rust-after.json", after)
    same(after, before, "Rust source changed on handback")
    print("fresh Go restart at 3, appended 4, cold read OK", flush=True)


def validation_only(args, folder, identity):
    missing = folder / "never-create"
    flags = binding(folder, missing, identity, "validation")
    command([args.server, *flags, "-t"], folder, "validation", trace=True)
    check(not missing.exists(), "validation created storage")
    for line in (folder / "validation.trace").read_text().splitlines():
        if "execve(" in line:
            continue
        check(str(missing) not in line, line)
        check(not re.search(r"O_(?:WRONLY|RDWR|CREAT|TRUNC|TMPFILE|APPEND)", line), line)
        check(not re.search(r"\b(?:bind|listen|connect|mkdir\w*|rename\w*|creat|unlink\w*|"
                            r"(?:f|l)?(?:chmod|chown)\w*|truncate|ftruncate|fsync|fdatasync|"
                            r"(?:sym)?link\w*|rmdir|utime\w*)\(", line), line)
    print("-t performed no target access, mutation or bind", flush=True)


def trace_commit(args, folder, root, identity):
    # Trace the test and its child. This preserves the normal harness lifetime,
    # so SIGTERM still reaches the broker. Only synthetic test bytes appear.
    trace = folder / "commit.trace"
    calls = "execve,fsync,fdatasync,rename,renameat,renameat2,sendmsg,sendto,write,writev"
    exercise = """
import sys
sys.path.insert(0, sys.argv[1])
from wire import run, same
from js_cases import put
with run(sys.argv[2], args=sys.argv[3:]) as s:
    put(s(no_responders=True), 3, b"three")
same(s.process.returncode, 0)
"""
    cmd = ["strace", "-f", "-qq", "-y", "-s", "256", "-e", "trace=" + calls, "-o", trace,
           sys.executable, "-I", "-B", "-c", exercise, Path(__file__).resolve().parents[3] / "parity",
           args.server, *binding(folder, root, identity, "trace")]
    command(cmd, folder, "trace-publish")
    lines = trace.read_text().splitlines()
    directory = str(root / "jetstream-rust/$G/handoff-v1")
    expected = ["sync-data", "rename", "sync-directory", "puback"]
    timeline = []
    for line in lines:
        if "fsync(" in line and directory in line:
            check(line.endswith("= 0"), line)
            if directory + "/state.new>" in line:
                timeline.append("sync-data")
            elif directory + ">" in line:
                timeline.append("sync-directory")
        if "rename" in line and directory + "/state.bin" in line:
            check(directory + "/state.new" in line and line.endswith("= 0"), line)
            timeline.append("rename")
        if "MSG _INBOX.parity" in line and r'\"seq\":3' in line:
            check(re.search(r" = [1-9]\d*$", line), line)
            timeline.append("puback")
    same(timeline, expected, "bound broker must sync both data and namespace before PUBACK")
    print("observed broker commit", timeline, flush=True)


def competing(args, folder, go):
    # Use a different synthetic copy. This race is for one destination name.
    source = folder / "race-copy"
    dest = folder / "race-winner"
    shutil.copytree(go, source)
    cmd = [args.bridge, "handoff", "--stopped-copy", source, dest]
    before = manifest(source)
    procs = []
    try:
        for _ in range(2):
            procs.append(subprocess.Popen(cmd, cwd=folder, stdin=subprocess.DEVNULL,
                                          stdout=subprocess.PIPE, stderr=subprocess.PIPE))
        result = []
        for p in procs:
            out, err = p.communicate(timeout=20)
            result.append(dict(rc=p.returncode, stdout=out.decode(), stderr=err.decode()))
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
                p.wait()
    save(folder / "race.json", result)
    win, lose = sorted(result, key=lambda r: r["rc"])
    same((win["rc"], lose["rc"]), (0, 1))
    same(lose["stdout"], "")
    check("exists" in lose["stderr"], lose)
    same(win["stdout"], (dest / ".nats-handoff").read_text())
    check(not list(folder.glob(".nats-native-migrate-*")), "leaked staging")
    same(before, manifest(source))
    print("two bridge processes, one published identity", flush=True)
    trace_commit(args, folder, dest, win["stdout"].strip())


def damaged_copies(args, folder, go, opts):
    for label, name in [("block", "msgs/1.blk"), ("index", "msgs/index.db"),
                        ("config", "meta.inf")] + ([("progress", "obs/C/o.dat")] if opts else []):
        broken = folder / ("bad-" + label)
        dest = folder / ("unpublished-" + label)

        def fault(src, dst):
            data = bytearray(Path(src).read_bytes())
            if Path(src) == go / STORE / name:
                data[-1] ^= 1
            with open(dst, "xb") as f:
                f.write(data)

        shutil.copytree(go, broken, copy_function=fault)
        before = manifest(broken)
        cmd = [args.bridge, "handoff", "--stopped-copy", *opts, broken, dest]
        command(cmd, folder, "reject-" + label, error=b"offline migration rejected:")
        after = manifest(broken)
        save(folder / (label + "-manifest.json"), dict(before=before, after=after))
        same(after, before, "source changed during rejection")
        check(not dest.exists() and not list(folder.glob(".nats-native-migrate-*")),
              "published damaged input")
    print("refused damaged checkpoints with identical before/after manifests", flush=True)


def verify(args, folder, consumer, third=b""):
    folder.mkdir()
    go, observed = original(args, folder, consumer)
    source = folder / "stopped"
    shutil.copytree(go, source)
    before = {p.name: manifest(p) for p in (go, source)}
    save(folder / "before.json", before)
    dest = folder / "bound"
    opts = ["--durable", "C", "--ack-floor", "1"] if consumer else []
    cmd = [args.bridge, "handoff", "--stopped-copy", *opts, source, dest]
    refuse(args, folder, "ordinary-raw", source, b"refusing incompatible JetStream data")
    command([*cmd[:2], "--no", source, dest], folder, "no-attestation", error=b"--stopped-copy")
    command([*cmd[:-1], source / "inside"], folder, "nested", error=b"outside the source")
    if consumer:
        command([*cmd[:3], source, dest], folder, "unexpected-durable", error=b"consumer state")
        command([*cmd[:6], "2", source, dest], folder, "wrong-progress", error=b"ACK floor")
    if not third:
        damaged_copies(args, folder, go, opts)
    check(not dest.exists(), "failed conversion published a store")
    same(manifest(source), before[source.name])
    identity = command(cmd, folder, "import", trace=True,
                       env=dict(os.environ, TMPDIR=str(source))).decode().strip()
    check(re.fullmatch("[a-f0-9]{32}", identity), identity)
    same((dest / ".nats-handoff").read_text(), identity + "\n")
    inspect_copy(folder / "import.trace", args.bridge, source, before[source.name], dest)
    if not consumer:
        validation_only(args, folder, identity)
        competing(args, folder, go)
    bound = manifest(dest)
    command(cmd, folder, "no-clobber", error=b"already exists")
    same(manifest(dest), bound)
    cold = restart(args, folder, dest, identity, observed, consumer, third)
    handback(args, folder, dest, identity, cold, consumer, third)
    after = {p.name: manifest(p) for p in (go, source)}
    save(folder / "after.json", after)
    same(after, before, "source or stopped copy changed")
    print(folder.name, "original and copy unchanged, explicit round trip", flush=True)


def native_export(args, folder, consumer):
    # Start with a newly created ordinary Rust store, even for the durable
    # case. Use a separate receiver directory for the offline Go export.
    folder.mkdir()
    with run(args.server, directory=folder, args=ARGS) as server:
        baseline = setup_records(server(no_responders=True), consumer)
    same(server.process.returncode, 0)
    root = folder / "store"
    source = folder / "stopped"
    shutil.copytree(root, source)
    before = {p.name: manifest(p) for p in (root, source)}
    save(folder / "before.json", before)
    new = folder / "new-go"
    command([args.bridge, "native-to-go", "--stopped-copy", source, new], folder,
            "native-export", trace=True, env=dict(os.environ, TMPDIR=str(source)))
    inspect_copy(folder / "native-export.trace", args.bridge, source, before[source.name], new)
    flags = ["-js", "-sd", new]
    with run(args.oracle, args=flags, directory=folder) as server:
        c = server(no_responders=True)
        same(check_records(c, 2, consumer), baseline)
        if consumer:
            acked(c, 1, 1)
            acknowledge(c, 2, 0)
        ack = put(c, 3, b"three")
    same(server.process.returncode, 0)
    with run(args.oracle, args=flags, directory=folder) as server:
        c = server(no_responders=True)
        cold = check_records(c, 3, consumer, b"")
        if consumer:
            acked(c, 2, 1)
    same(server.process.returncode, 0)
    save(folder / "restart.json", dict(baseline=baseline, puback=ack, cold=cold))
    after = {p.name: manifest(p) for p in (root, source)}
    save(folder / "after.json", after)
    same(before, after)
    print(folder.name, "ordinary Rust writer, explicit export, Go cold read", cold, flush=True)


def original_id(args, folder):
    folder.mkdir()
    header = b"NATS/1.0\r\nNats-Msg-Id: go-first\r\nX-Tag: a\r\nX-Tag: b\r\n\r\n"
    body = bytes(range(256)) * 1024 + b"\x00\xff"
    with run(args.oracle, directory=folder, args=ARGS) as server:
        c = server(no_responders=True)
        create(c, storage="file")
        put(c, 1, body, header=header)
    same(server.process.returncode, 0)
    origin = folder / "store"
    source = folder / "stopped"
    shutil.copytree(origin, source)
    before = {p.name: manifest(p) for p in (origin, source)}
    save(folder / "before.json", before)
    bound = folder / "bound"
    identity = command([args.bridge, "handoff", "--stopped-copy", source, bound],
                       folder, "import").decode().strip()
    flags = binding(folder, bound, identity)
    for n in (1, 2):
        with run(args.server, directory=folder, args=flags) as server:
            c = server(no_responders=True)
            put(c, 1, b"different body", header=header, duplicate=True)
            get(c, {"seq": 1}, 1, "events.a", body, header)
            same(state(c)["messages"], n)
            if n == 1:
                put(c, 2, TWO, "events.b")
            get(c, {"seq": 2}, 2, "events.b", TWO)
        same(server.process.returncode, 0)
    new = folder / "new-go"
    command([args.bridge, "handback", "--stopped-copy", "--handoff-id", identity, bound, new],
            folder, "return")
    with run(args.oracle, directory=folder, args=["-js", "-sd", new]) as server:
        c = server(no_responders=True)
        put(c, 1, b"different body", header=header, duplicate=True)
        get(c, {"seq": 1}, 1, "events.a", body, header)
        get(c, {"seq": 2}, 2, "events.b", TWO)
        same(state(c)["messages"], 2)
    same(server.process.returncode, 0)
    after = {p.name: manifest(p) for p in (origin, source)}
    same(before, after)
    save(folder / "after.json", after)
    print("Go-origin ID dedup, repeated headers and", len(body), "binary bytes intact", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("oracle", "server", "bridge", "out"):
        parser.add_argument("--" + name, type=lambda p: Path(p).resolve(), required=True)
    args = parser.parse_args()
    same((platform.system(), platform.machine()), ("Linux", "x86_64"))
    same(sha(args.oracle.read_bytes()), ORACLE_SHA)
    same(subprocess.check_output([args.oracle, "-v"], text=True).strip(), "nats-server: v" + VERSION)
    for exe in (args.server, args.bridge):
        check(os.access(exe, os.X_OK) and sha(exe.read_bytes()) != ORACLE_SHA, "Rust binary needed")
    args.out.mkdir()
    print("Go test oracle", COMMIT, ORACLE_SHA, flush=True)
    verify(args, args.out / "plain", False)
    verify(args, args.out / "durable", True)
    verify(args, args.out / "retry", True, THIRD)
    original_id(args, args.out / "go-id")
    native_export(args, args.out / "native-plain", False)
    native_export(args, args.out / "native-durable", True)


if __name__ == "__main__":
    main()
