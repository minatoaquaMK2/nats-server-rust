#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Linux socket test of Rust writes followed by ordinary Go opens on fresh test disks."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import re
import signal
import stat
import struct
import subprocess
import sys

from read_stream import COMMIT, ORACLE_SHA, VERSION, manifest, save, sha
from compare import timestamp
from js_cases import (api, commit, consumer_state, create, delivery, durable, fetch,
                      get, put, state)
from wire import Message, check, run, same

STORE = Path("jetstream/$G/streams/CASE")
HEADER = b"NATS/1.0\r\nNats-Msg-Id: second\r\nX-Tag: red\r\nX-Tag: blue\r\n\r\n"
ONE = ("events.a", b"one", b"")
TWO = ("events.b", b"\0\xff\r\ntwo", b"")
RICH = ("events.b", bytes(range(256)) * 257 + b"\0\xff\r\ntwo", HEADER)
THREE = ("events.a", b"three", b"")


class KilledAfterAck(BaseException):
    """The child has already been reaped. Bypass run()'s live-server assertion."""


def oracle_binary(exe):
    same((platform.system(), platform.machine()), ("Linux", "x86_64"))
    same(sha(exe.read_bytes()), ORACLE_SHA)
    same(subprocess.check_output([exe, "-v"], text=True).strip(), "nats-server: v" + VERSION)


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace-exec", action="store_true", help="verify all child executions with strace")
    for key in ("server", "oracle", "out"):
        parser.add_argument("--" + key, type=lambda s: Path(s).absolute(), required=True)
    args = parser.parse_args()
    oracle_binary(args.oracle)
    check(os.access(args.server, os.X_OK) and sha(args.server.read_bytes()) != ORACLE_SHA,
          "expected the Rust broker")
    args.out.mkdir(mode=0o700)
    print("Go test oracle", COMMIT, ORACLE_SHA, flush=True)
    return args


def identify(server, exe, flags):
    pid = server.process.pid
    proc = Path("/proc") / str(pid)
    argv = (proc / "cmdline").read_bytes().rstrip(b"\0").decode().split("\0")
    same(argv, [str(exe), "-a", "127.0.0.1", "-p", str(server.port), *flags])
    same((proc / "exe").resolve(), exe.resolve())
    same((proc / "cwd").resolve(), server.root.resolve())
    return dict(pid=pid, argv=argv, cwd=str(server.root))


def config(folder):
    store = folder / "store"
    check(not store.exists(), "only a new synthetic disk is allowed")
    conf = folder / "writer.conf"
    conf.write_text('jetstream { store_dir: ' + json.dumps(str(store)) +
                    ', rust_go_filestore: "create" }\n')
    return store, ["-c", str(conf)]


def read_wire(c, records, consumer=False):
    summary = state(c)
    same(summary, dict(messages=len(records), first_seq=int(bool(records)), last_seq=len(records), consumer_count=int(consumer)))
    info = api(c, "STREAM.INFO.CASE", "stream_info")
    same(info["config"]["storage"], "file")
    same(info["config"]["subjects"], ["events.>"])
    same(info["state"].get("num_deleted", 0), 0)
    same(info["state"].get("num_subjects", 0), len({s for s, _, _ in records}))
    total = sum((34 if h else 30) + len(s) + len(h) + len(b) for s, b, h in records)
    same(info["state"]["bytes"], total, "file accounting")
    times = []
    for i, (subject, body, header) in enumerate(records, 1):
        get(c, {"seq": i}, i, subject, body, header)
        msg = api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", {"seq": i})["message"]
        times.append(timestamp(msg["time"]))
    return dict(**summary, created=timestamp(info["created"]), times=times, bytes=total)


def raw(store, records, consumer=False):
    """Independent record framing check. No helper process or disk conversion."""
    files = manifest(store)
    expected = ["meta.inf", "meta.sum", "msgs/1.blk", "msgs/index.db"]
    directories = [*STORE.parents, STORE, STORE / "msgs", STORE / "obs"]
    if consumer:
        directories.append(STORE / "obs/C")
        expected.extend(["obs/C/meta.inf", "obs/C/meta.sum", "obs/C/o.dat"])
        position = (store / STORE / "obs/C/o.dat").read_bytes()
        same(position[:2], bytes([22, 2]), "Go consumer state v2")
    same({k for k, v in files.items() if v["sha256"]}, {str(STORE / p) for p in expected})
    same({k for k, v in files.items() if not v["sha256"]},
         {str(p) for p in directories})
    for path, v in files.items():
        same(v["uid"], os.getuid(), path)
        same(stat.S_IMODE(v["mode"]), 0o600 if v["sha256"] else 0o700, path)
        if v["sha256"]:
            same(v["nlink"], 1, path)
    block = (store / STORE / "msgs/1.blk").read_bytes()
    offset, times = 0, []
    for seq, (subject, body, header) in enumerate(records, 1):
        word, n, ns, slen = struct.unpack_from("<IQqH", block, offset)
        length = word & 0x7fff_ffff
        same((word >> 31, n, slen), (int(bool(header)), seq, len(subject)))
        expected = subject.encode() + (struct.pack("<I", len(header)) if header else b"") + header + body
        same(block[offset + 22:offset + length - 8], expected)
        offset += length
        times.append(ns)
    same(offset, len(block))
    created = timestamp(json.loads((store / STORE / "meta.inf").read_bytes())["Created"])
    return files, dict(messages=len(records), first_seq=int(bool(records)), last_seq=len(records), consumer_count=int(consumer),
                       created=created, times=times, bytes=offset)


def progress(c, consumer_seq, stream_seq, remaining, outstanding=False):
    current = consumer_state(c)
    pair = dict(consumer_seq=consumer_seq, stream_seq=stream_seq)
    floor = dict(consumer_seq=0, stream_seq=0) if outstanding else pair
    same(current, dict(delivered=pair, ack_floor=floor,
                       num_ack_pending=int(outstanding), num_pending=remaining))
    return current


def indexed_records(count):
    # Distinct subjects, a long token, an empty body and two-byte varints.
    return [(f"events.{seq}" + ("x" * 130 if seq == 128 else ""),
             bytes([seq, 0, 255]) * (seq % 7),
             b"NATS/1.0\r\nX-Order: boundary\r\n\r\n" if seq in (127, 128) else b"")
            for seq in range(1, count + 1)]


def test(args, case, *, kill=False, rich=False, consumer=False, retry=False, count=None):
    folder = args.out / case
    folder.mkdir(mode=0o700)
    store, flags = config(folder)
    records = [ONE, RICH if rich else TWO] if count is None else indexed_records(count)
    journal = []
    live = None
    try:
        with run(args.server, args=flags, directory=folder) as rust:
            journal.append(identify(rust, args.server, flags))
            c = rust(no_responders=True)
            same(c.info.get("jetstream"), True)
            create(c, storage="file")
            acks = []
            for seq, (subject, body, header) in enumerate(records, 1):
                acks.append(put(c, seq, body, subject, header))
            if consumer:
                durable(c)
                first = fetch(c)
                delivery(first, body=b"one", pending=1)
                if retry:
                    same(c.request(first.reply, b"-NAK"), Message("_INBOX.parity", "req"))
                    retried = fetch(c)
                    delivery(retried, body=b"one", pending=1, delivered=2, attempt=2)
                else:
                    commit(c, first)
            if kill:
                rust.process.kill()
                same(rust.process.wait(timeout=5), -signal.SIGKILL)
                raise KilledAfterAck
            if consumer:
                progress(c, 1, 1, 1)
            live = read_wire(c, records, consumer)
            frozen = manifest(store)
    except KilledAfterAck:
        check(kill, "unexpected SIGKILL")
    same(rust.process.returncode, -signal.SIGKILL if kill else 0)
    journal[-1].update(rc=rust.process.returncode, acks=acks)
    files, expected = raw(store, records, consumer)
    if consumer:
        position = (store / STORE / "obs/C/o.dat").read_bytes()
        if retry:
            same(position[:7], bytes([22, 2, 0, 0, 2, 1, 1]))
        else:
            same(position, bytes([22, 2, 1, 1, 1, 1, 0, 0]))
        journal[-1]["o.dat"] = position.hex()
    if not kill:
        same(frozen, files, "shutdown must not construct or change the Go files")
        same(live, expected)
    save(folder / "rust-files.json", files)
    save(folder / "rust.json", journal[0])
    flags = ["-js", "-sd", str(store)]
    same(manifest(store), files, "same disk immediately before exec")
    with run(args.oracle, args=flags, directory=folder) as go:
        journal.append(identify(go, args.oracle, flags))
        c = go(no_responders=True)
        observed = read_wire(c, records, consumer)
        same(observed, expected, "Go live state must equal Rust disk")
        if consumer:
            steps = []
            if retry:
                steps.append(progress(c, 2, 1, 1, True))
                info = api(c, "CONSUMER.INFO.CASE.C", "consumer_info")
                same(info["num_redelivered"], 1)
                # The old delivery address must still settle the recovered pending entry.
                commit(c, retried)
            steps.append(progress(c, 1 + int(retry), 1, 1))
            subject, body, header = records[1]
            second = fetch(c)
            delivery(second, seq=2, delivered=2 + int(retry), subject=subject, body=body, header=header)
            commit(c, second)
            steps.append(progress(c, 2 + int(retry), 2, 0))
            journal[-1]["consumer"] = steps
        if rich:
            put(c, 2, b"duplicate", "events.b", HEADER, duplicate=True)
            same(read_wire(c, records, consumer), observed)
        appended = put(c, len(records) + 1, THREE[1])
        after = read_wire(c, [*records, THREE], consumer)
    same(go.process.returncode, 0)
    journal[-1].update(rc=0, recovered=observed, puback=appended, after=after)
    first_go = manifest(store)
    for key in (".", str(STORE), str(STORE / "msgs/1.blk")):
        for field in ("dev", "ino"):
            same(first_go[key][field], files[key][field], f"same {key} {field}")
    save(folder / "go-files.json", first_go)
    with run(args.oracle, args=flags, directory=folder) as restart:
        journal.append(identify(restart, args.oracle, flags))
        c = restart(no_responders=True)
        final = read_wire(c, [*records, THREE], consumer)
        same(final, after, "second cold Go start")
        if consumer:
            journal[-1]["consumer"] = progress(c, 2 + int(retry), 2, 1)
    same(restart.process.returncode, 0)
    journal[-1].update(rc=0, recovered=final)
    save(folder / "journal.json", journal)
    print(case, "PASS", rust.process.returncode, "Go cold last", observed["last_seq"],
          "append", appended, "Go restarted last", final["last_seq"], flush=True)


CASES = {
    "plain": {},
    "kill": dict(kill=True),
    "headers": dict(rich=True),
    "headers-kill": dict(kill=True, rich=True),
    "durable": dict(consumer=True),
    "durable-kill": dict(consumer=True, kill=True, rich=True),
    "pending-kill": dict(consumer=True, kill=True, retry=True),
    "empty": dict(count=0),
    "index": dict(count=130),
}


def traced(args):
    trace = args.out / "exec.trace"
    out = args.out / "disks"
    cmd = [sys.executable, "-B", str(Path(__file__).absolute()), "--server", str(args.server),
           "--oracle", str(args.oracle), "--out", str(out)]
    subprocess.run(["strace", "-f", "-qq", "-s", "4096", "-o", trace,
                    "-e", "trace=execve,execveat", *cmd], check=True, timeout=240)
    expected = [cmd, [str(args.oracle), "-v"]]
    for case in CASES:
        journal = json.loads((out / case / "journal.json").read_text())
        same([event["argv"][0] for event in journal],
             list(map(str, [args.server, args.oracle, args.oracle])))
        expected.extend(event["argv"] for event in journal)
    seen = []
    for line in trace.read_text().splitlines():
        if "execve" in line:
            matched = re.search(r'execve\("([^"]+)", (\[.*?\]), .*\) += 0$', line)
            check(matched, line)
            argv = json.loads(matched[2])
            same(argv[0], matched[1])
            seen.append(argv)
    same(seen, expected, "every executable and argument must match the live process journal")
    save(args.out / "exec.json", seen)
    print("PASS exact exec chain,", len(seen), "execve calls, no converter", flush=True)


def main():
    args = arguments()
    if args.trace_exec:
        return traced(args)
    for case, options in CASES.items():
        test(args, case, **options)


if __name__ == "__main__":
    main()
