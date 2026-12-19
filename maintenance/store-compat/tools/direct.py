#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Pinned Go -> explicit cold Rust -> Go, same disposable -sd, no import."""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
import fcntl
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys

from takeover_digest import digest
from write_go import (HEADER, ONE, RICH, STORE, THREE, TWO, KilledAfterAck, arguments,
                      check, identify, manifest, put, raw, read_wire, run, same, save)
from wire import ports
from js_cases import commit, create, delivery, durable, fetch
from write_go import progress

FOUR = ("events.c", b"four", b"")


def transition(store, sealed):
    """Operator action on this test's stopped, newly generated fixture only."""
    files = manifest(store)
    for name, item in files.items():
        same(item["uid"], os.getuid())
        if item["sha256"]:
            same(item["nlink"], 1)
        mode = 0o600 if item["sha256"] else 0o700
        if sealed and name != ".":
            mode &= ~0o200
        (store / name).chmod(mode)
    same(digest(manifest(store)), digest(files))


def protected(store):
    files = manifest(store)
    for name, item in files.items():
        expected = 0o700 if name == "." else 0o400 if item["sha256"] else 0o500
        same(stat.S_IMODE(item["mode"]), expected, name)
    return files


def configure(folder, pin, floor=None):
    position = "" if floor is None else f', durable: "C", ack_floor: {floor}'
    conf = folder / f"{pin}.conf"
    conf.write_text('jetstream { store_dir: ' + json.dumps(str(folder / "store")) +
                    ', rust_go_filestore: { mode: "takeover", sha256: "' + pin + '"' + position + ' } }\n')
    return ["-c", str(conf)]


def refused(exe, flags, store, journal, reason):
    before = manifest(store)
    argv = [str(exe), "-a", "127.0.0.1", "-p", str(ports(1)[0]), *flags]
    p = subprocess.run(argv, cwd=store.parent, stdin=subprocess.DEVNULL,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=10)
    journal.append(dict(argv=argv, rc=p.returncode, output=p.stdout))
    check(p.returncode > 0 and reason in p.stdout, (argv, p.returncode, p.stdout))
    same(manifest(store), before, reason)


def advance(c, records, seq):
    subject, body, header = records[seq - 1]
    msg = fetch(c)
    delivery(msg, seq=seq, delivered=seq, subject=subject, body=body, header=header,
             pending=len(records) - seq)
    commit(c, msg)


@contextmanager
def root_lock_only(store):
    """Negative control. No Rust process and no second writer."""
    store.mkdir(mode=0o700)
    fd = os.open(store, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
        check(os.path.samestat(os.fstat(fd), store.stat()), "same root while Go was writing")
    finally:
        os.close(fd)


def test(args, case, kill=False, consumer=False):
    folder = args.out / case
    folder.mkdir(mode=0o700)
    store = folder / "store"
    flags = ["-js", "-sd", str(store)]
    records = [ONE, RICH if kill else TWO]
    journal = []
    control = case == "clean"
    lock = root_lock_only(store) if control else nullcontext()
    with lock, run(args.oracle, args=flags, directory=folder) as go:
        journal.append(identify(go, args.oracle, flags))
        c = go(no_responders=True)
        create_stream(c, records)
        if consumer:
            durable(c)
            advance(c, records, 1)
            journal[-1]["consumer"] = progress(c, 1, 1, 1)
        original = read_wire(c, records, consumer)
    same(go.process.returncode, 0)
    journal[-1].update(rc=0, state=original, exclusive_root_flock=control)
    if control:
        print("PASS Go wrote through an exclusive directory flock with no other writer", flush=True)
    before = manifest(store)
    save(folder / "go.json", before)
    block = store / STORE / "msgs/1.blk"
    original_data = block.read_bytes()
    receipt = digest(before)
    config = configure(folder, receipt, 1 if consumer else None)
    store.chmod(0o700)
    refused(args.server, flags, store, journal, "refusing incompatible JetStream data")
    refused(args.server, config, store, journal, "non-writable")
    with block.open("r+b") as held:
        transition(store, True)
        refused(args.server, config, store, journal, "read lease")
        same(held.tell(), 0)
    refused(args.oracle, flags, store, journal, "storage directory is not writable")
    sealed = protected(store)
    save(folder / "sealed.json", sealed)
    try:
        with run(args.server, args=config, directory=folder) as rust:
            journal.append(identify(rust, args.server, config))
            c = rust(no_responders=True)
            same(read_wire(c, records, consumer), original, "same Go time/bytes/body/header before mutation")
            if kill:
                put(c, 2, b"ignored", "events.b", HEADER, duplicate=True)
            if consumer:
                journal[-1]["restored"] = progress(c, 1, 1, 1)
            same(manifest(store), sealed, "opening, GET and duplicate must leave Go files untouched")
            if consumer and not kill:
                advance(c, records, 2)
                journal[-1]["settled"] = progress(c, 2, 2, 0)
            ack = put(c, 3, THREE[1])
            if kill:
                if consumer:
                    advance(c, [*records, THREE], 2)  # kill immediately after +ACK confirmation
                rust.process.kill()
                same(rust.process.wait(timeout=5), -signal.SIGKILL)
                raise KilledAfterAck
            synced = protected(store)
    except KilledAfterAck:
        check(kill, "unexpected SIGKILL")
    same(rust.process.returncode, -signal.SIGKILL if kill else 0)
    journal[-1].update(rc=rust.process.returncode, ack=ack)
    after = protected(store)
    if not kill:
        same(synced, after, "no work at shutdown")
    same(set(after), set(sealed))
    same(after["."]["ino"], sealed["."]["ino"])
    check(after["jetstream"]["ino"] != sealed["jetstream"]["ino"], "generation not replaced")
    check(block.read_bytes().startswith(original_data), "lost original record bytes")
    save(folder / "after.json", after)
    refused(args.server, config, store, journal, "receipt mismatch")
    refused(args.oracle, flags, store, journal, "storage directory is not writable")
    if consumer:
        same((store / STORE / "obs/C/o.dat").read_bytes(), bytes([22, 2, 2, 2, 2, 2, 0, 0]))
    config = configure(folder, digest(after), 2 if consumer else None)
    records.append(THREE)
    with run(args.server, args=config, directory=folder) as again:
        journal.append(identify(again, args.server, config))
        c = again(no_responders=True)
        recovered = read_wire(c, records, consumer)
        if consumer:
            journal[-1]["consumer"] = progress(c, 2, 2, 1)
        if kill:
            put(c, 2, b"ignored", "events.b", HEADER, duplicate=True)
    same(again.process.returncode, 0)
    journal[-1].update(rc=0, state=recovered)
    same(manifest(store), after)
    transition(store, False)
    files, disk = raw(store, records, consumer)
    same(disk, recovered)
    with run(args.oracle, args=flags, directory=folder) as go:
        journal.append(identify(go, args.oracle, flags))
        c = go(no_responders=True)
        same(read_wire(c, records, consumer), recovered)
        if consumer:
            journal[-1]["restored"] = progress(c, 2, 2, 1)
            advance(c, records, 3)
            journal[-1]["settled"] = progress(c, 3, 3, 0)
        if kill:
            put(c, 2, b"ignored", "events.b", HEADER, duplicate=True)
        ack = put(c, 4, FOUR[1], FOUR[0])
        records.append(FOUR)
        final = read_wire(c, records, consumer)
    same(go.process.returncode, 0)
    journal[-1].update(rc=0, ack=ack, state=final)
    same(manifest(store)[str(STORE / "msgs/1.blk")]["ino"], files[str(STORE / "msgs/1.blk")]["ino"])
    with run(args.oracle, args=flags, directory=folder) as restart:
        journal.append(identify(restart, args.oracle, flags))
        c = restart(no_responders=True)
        same(read_wire(c, records, consumer), final)
        if consumer:
            journal[-1]["consumer"] = progress(c, 3, 3, 1)
    same(restart.process.returncode, 0)
    journal[-1].update(rc=0, state=final)
    save(folder / "journal.json", journal)
    print("PASS", case, receipt, "->", digest(after), "Go 1/2, Rust 3, Go 4", flush=True)


def create_stream(c, records):
    create(c, storage="file")
    for seq, (subject, body, header) in enumerate(records, 1):
        put(c, seq, body, subject, header)


CASES = {"clean": {}, "kill-rich": dict(kill=True), "durable": dict(consumer=True),
         "kill-after-ack": dict(kill=True, consumer=True)}


def traced(args):
    trace = args.out / "exec.trace"
    out = args.out / "disks"
    cmd = [sys.executable, "-B", str(Path(__file__).absolute()), "--server", str(args.server),
           "--oracle", str(args.oracle), "--out", str(out)]
    subprocess.run(["strace", "-f", "-qq", "-s", "4096", "-o", trace,
                    "-e", "trace=execve,execveat", *cmd], check=True, timeout=360)
    expected = [cmd, [str(args.oracle), "-v"]]
    for case in CASES:
        journal = json.loads((out / case / "journal.json").read_text())
        expected.extend(event["argv"] for event in journal)
    seen = []
    for line in trace.read_text().splitlines():
        if "execve" in line:
            matched = re.search(r'execve\("([^"]+)", (\[.*?\]), .*\) += 0$', line)
            check(matched, line)
            argv = json.loads(matched[2])
            same(argv[0], matched[1])
            seen.append(argv)
    same(seen, expected, "expected the exact tested commands only")
    save(args.out / "exec.json", seen)
    print("PASS exact exec chain,", len(seen), "execve calls, no conversion", flush=True)


def main():
    args = arguments()
    check(os.geteuid() != 0, "requires unprivileged Linux")
    if args.trace_exec:
        return traced(args)
    for case, options in CASES.items():
        test(args, case, **options)


if __name__ == "__main__":
    main()
