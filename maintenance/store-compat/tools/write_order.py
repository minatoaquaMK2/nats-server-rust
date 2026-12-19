#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check Linux persistence order and inject I/O errors into a disposable broker."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import re
import signal
import subprocess
import sys

from write_go import ONE, TWO, STORE, config, identify, oracle_binary, progress, raw, read_wire
from read_stream import manifest, save
from handoff import command
from js_cases import answer, commit, create, delivery, durable, fetch, put
from wire import check, run, same

UNAVAILABLE = {"error": {"code": 503, "err_code": 10077, "description": "JetStream store unavailable"}}
TRACE = "execve,execveat,fsync,fdatasync,rename,renameat,renameat2,sendmsg,sendto,write,writev"
STREAM_FILES = ["meta.inf", "meta.sum", "msgs/1.blk", "msgs/index.db"]
CONSUMER_FILES = ["obs/C/meta.inf", "obs/C/meta.sum", "obs/C/o.dat"]


class CommitInterrupted(BaseException):
    """The broker was reaped while processing the second publication."""


def crash_exercise(broker, folder):
    _, flags = config(folder)
    try:
        with run(broker, args=flags, directory=folder) as server:
            identity = identify(server, broker, flags)
            c = server(no_responders=True)
            create(c, storage="file")
            put(c, 1, b"one")
            try:
                reply = c.request(TWO[0], TWO[1])
            except (EOFError, ConnectionResetError):
                same(server.process.wait(timeout=5), -signal.SIGKILL)
                identity["rc"] = server.process.returncode
                raise CommitInterrupted
            raise AssertionError(f"broker replied before crash: {reply!r}")
    except CommitInterrupted:
        print(json.dumps(identity))


def exercise(broker, folder, fail):
    store, flags = config(folder)
    with run(broker, args=flags, directory=folder) as server:
        identity = identify(server, broker, flags)
        c = server(no_responders=True)
        create(c, storage="file")
        put(c, 1, b"one")
        if fail == "publish":
            same(answer(c, TWO[0], TWO[1]), UNAVAILABLE)
        else:
            put(c, 2, TWO[1], TWO[0])
            durable(c)
            first = fetch(c)
            if fail == "deliver":
                same((first.subject, first.reply, json.loads(first.body)), ("_INBOX.pull", "", UNAVAILABLE))
            else:
                delivery(first, body=b"one", pending=1)
                if fail == "ack":
                    same(json.loads(c.request(first.reply, b"+ACK").body), UNAVAILABLE)
                else:
                    commit(c, first)
        if fail:
            same(answer(c, TWO[0], TWO[1]), UNAVAILABLE)
            same(answer(c, "$JS.API.STREAM.INFO.CASE"), UNAVAILABLE)
    same(server.process.returncode, 0)
    print(json.dumps(identity))


def trace(folder, broker, fail="", inject=""):
    folder.mkdir(mode=0o700)
    path = folder / "order.trace"
    cmd = ["strace", "-f", "-qq", "-y", "-s", "320", "-o", path, "-e", "trace=" + TRACE]
    if inject:
        cmd += ["-e", "inject=" + inject]
    # strace injection counts calls per thread. Keep the executor mapping stable.
    proc_env = dict(os.environ, TOKIO_WORKER_THREADS="1")
    cmd.extend([sys.executable, "-B", Path(__file__).absolute(), "--exercise", broker, folder, fail])
    p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                       timeout=45, cwd=folder, env=proc_env)
    save(folder / "run.json", dict(argv=list(map(str, cmd)), rc=p.returncode,
                                   stdout=p.stdout, stderr=p.stderr, workers=1))
    same(p.returncode, 0, p.stderr)
    lines = path.read_text().splitlines()
    same([s.split('"')[1] for s in lines if re.search(r"\bexecve(?:at)?\(", s)],
         [sys.executable, str(broker)], "only the harness and broker may execute")
    if fail == "crash":
        check(any("killed by SIGKILL" in line for line in lines), "missing crash")
        check(not any("MSG _INBOX.parity" in s and r'\"seq\":2' in s for s in lines),
              "unexpected PubAck")
        return lines
    failed = [s for s in lines if "(INJECTED)" in s]
    same(len(failed), int(bool(fail)), failed)
    if fail:
        check("EIO" in failed[0], failed)
        check(not any("MSG _INBOX.parity" in s and r'\"seq\":2' in s
                      for s in lines[lines.index(failed[0]):]), "success after I/O error")
        check(any("MSG _INBOX." in s and "10077" in s for s in lines), "missing failure response")
    return lines


def validation(broker, folder):
    folder.mkdir(mode=0o700)
    root, flags = config(folder)
    command([broker, *flags, "-t"], folder, "syntax", trace=True)
    check(not root.exists(), "-t created the target")
    for line in (folder / "syntax.trace").read_text().splitlines():
        if "execve(" in line:
            continue
        check(str(root) not in line, line)
        check(not re.search(r"O_(?:WRONLY|RDWR|CREAT|TRUNC|TMPFILE|APPEND)", line), line)
        check(not re.search(r"\b(?:bind|listen|connect|mkdir\w*|rename\w*|creat|unlink\w*|"
                            r"(?:f|l)?(?:chmod|chown)\w*|truncate|ftruncate|fsync|fdatasync|"
                            r"(?:sym)?link\w*|rmdir|utime\w*)\(", line), line)
    print("PASS -t without storage or bind", flush=True)


def timeline(folder, lines):
    """Check each response against the entire preceding commit, not just an fsync count."""
    store = folder / "store"
    events = []
    counts = {}
    targets = {}
    transaction = 0
    actions = ["create", "pub1", "pub2", "consumer", "deliver", "ack"]
    expected = [r'\"config\":', r'\"seq\":1,', r'\"seq\":2,', r'\"ack_floor\":',
                'MSG events.a p $JS.ACK.CASE.C.1.1.1.', r'MSG _INBOX.parity req 0\r\n\r\n']
    result = []
    for number, line in enumerate(lines, 1):
        match = re.match(r"^(\d+)\s+(fsync|renameat2)\(", line)
        if match:
            tid, name = match.groups()
            key = (tid, name)
            counts[key] = counts.get(key, 0) + 1
            check(line.endswith("= 0"), line)
            if name == "fsync":
                synced = re.search(r"fsync\(\d+<([^>]+)>\)", line)[1]
                if not synced.startswith(str(store)):
                    continue  # initial NOREPLACE and parent sync
                if synced == str(store):
                    label = "root"
                else:
                    rel = Path(synced).relative_to(store)
                    check(rel.parts[0].startswith("nats-write-pending-"), line)
                    label = str(Path(*rel.parts[1:]))
            else:
                if "RENAME_NOREPLACE" in line:
                    check('"store"' in line and transaction == 0, line)
                    continue
                check('"jetstream", RENAME_EXCHANGE' in line and line.count("<" + str(store) + ">") == 2,
                      line)
                label = "exchange"
            events.append(label)
            targets.setdefault((transaction, label), f"{name}:error=EIO:when={counts[key]}")
        elif "MSG _INBOX.parity" in line or "MSG events.a p " in line:
            check(re.search(r" = [1-9]\d*$", line), line)
            check(expected[transaction] in line, line)
            files = STREAM_FILES + (CONSUMER_FILES + ["obs/C"] if transaction >= 3 else [])
            required = ["$G/streams/CASE/" + item for item in [*files, "msgs", "obs"]]
            required += ["$G/streams/CASE", "$G/streams", "$G", ".", "exchange", "root", "root"]
            same(events, required, actions[transaction] + " before response")
            result.append(dict(action=actions[transaction], sequence=events, response_line=number))
            transaction += 1
            events = []
    same(transaction, len(actions))
    same(events, [], "no additional commit on shutdown")
    save(folder / "commits.json", result)
    print("PASS ordered commits", actions, flush=True)
    return targets


def verify_fault(path, fail, label, lines):
    files = manifest(path / "store")
    save(path / "after.json", files)
    failed = next(line for line in lines if "(INJECTED)" in line)
    if label == "exchange":
        check("RENAME_EXCHANGE" in failed, failed)
    elif label == "root":
        check("<" + str(path / "store") + ">" in failed, failed)
    else:
        check(label + ">" in failed, failed)
    current = path / "store" / STORE
    block = (current / "msgs/1.blk").read_bytes()
    if fail == "publish" and label != "root":
        raw(path / "store", [ONE])
        same(len(block), 41)
    else:
        same(len(block), 86)
        same(block[30:33], ONE[1])
        same(block[71:-8], TWO[1])
    if fail == "deliver":
        same((current / "obs/C/o.dat").read_bytes(), bytes([22, 2, 0, 0, 0, 0, 0, 0]))
    elif fail == "ack":
        pending = (current / "obs/C/o.dat").read_bytes()
        same(pending[:7], bytes([22, 2, 0, 0, 1, 1, 1]))
    stale = [p for p in (path / "store").iterdir() if p.name != "jetstream"]
    same(len(stale), int(label == "root"))
    if stale:
        check(stale[0].name.startswith("nats-write-pending-"), stale)
        same(len((stale[0] / "$G/streams/CASE/msgs/1.blk").read_bytes()), 41)
    print("PASS", fail, label, "EIO, 503, no positive reply, visible block", len(block), flush=True)


def cold_recovery(oracle, folder, fail, label):
    root = folder / "store"
    flags = ["-js", "-sd", str(root)]
    records = [ONE] if fail == "publish" and label != "root" else [ONE, TWO]
    stale = {p: manifest(p) for p in root.iterdir() if p.name != "jetstream"}
    with run(oracle, args=flags, directory=folder) as go:
        observation = identify(go, oracle, flags)
        c = go(no_responders=True)
        observation["read"] = read_wire(c, records, fail != "publish")
        if fail == "deliver":
            observation["consumer"] = progress(c, 0, 0, 2)
            delivery(fetch(c), body=b"one", pending=1)
        elif fail == "ack":
            observation["consumer"] = progress(c, 1, 1, 1, True)
    same(go.process.returncode, 0)
    same({p: manifest(p) for p in root.iterdir() if p.name != "jetstream"}, stale)
    save(folder / "cold.json", observation)
    print("PASS Go accepted only the last visible checkpoint", fail, label, len(records), flush=True)


def check_crash(folder, args, targets, label):
    # In the before case suppress the exchange. In the after case interrupt
    # the second root sync, following one successful sync of the new name.
    earlier = label == "exchange"
    rule, ordinal = targets[(2, label)].rsplit("=", 1)
    rule = rule.replace(":error=EIO", ":error=EINTR:signal=SIGKILL")
    lines = trace(folder, args.server, "crash", rule + "=" + str(int(ordinal) + int(not earlier)))
    store = folder / "store"
    save(folder / "interrupted.json", manifest(store))
    switched = [i for i, s in enumerate(lines) if "RENAME_EXCHANGE" in s and s.endswith("= 0")]
    same(len(switched), 2 if earlier else 3)
    syncs = [s for s in lines[switched[-1]+1:] if "fsync(" in s and
             "<" + str(store) + ">" in s and s.endswith("= 0")]
    same(len(syncs), 2 if earlier else 1)
    other = [p for p in store.iterdir() if p.name != "jetstream"]
    same(len(other), int(earlier))
    visible = (store / STORE / "msgs/1.blk").read_bytes()
    if earlier:
        check(other[0].name.startswith("nats-write-pending-"), other)
        prepared = (other[0] / "$G/streams/CASE/msgs/1.blk").read_bytes()
        same(visible, prepared[:41])
        same(prepared[71:-8], TWO[1])
    else:
        raw(store, [ONE, TWO])
    if args.oracle:
        cold_recovery(args.oracle, folder, "publish", label)
    print("PASS SIGKILL before PubAck", label, "active block", len(visible), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=lambda path: Path(path).absolute())
    parser.add_argument("--oracle", type=lambda path: Path(path).absolute())
    parser.add_argument("--out", required=True, type=lambda path: Path(path).absolute())
    args = parser.parse_args()
    same(platform.system(), "Linux")
    if args.oracle:
        oracle_binary(args.oracle)
    args.out.mkdir(mode=0o700)
    validation(args.server, args.out / "validation")
    control = args.out / "control"
    targets = timeline(control, trace(control, args.server))
    for case, transaction, fail, label in [
            ("block", 2, "publish", "$G/streams/CASE/msgs/1.blk"),
            ("index", 2, "publish", "$G/streams/CASE/msgs/index.db"),
            ("metadata", 2, "publish", "$G/streams/CASE/meta.sum"),
            ("directory", 2, "publish", "$G/streams"),
            ("exchange", 2, "publish", "exchange"),
            ("parent", 2, "publish", "root"),
            ("delivery", 4, "deliver", "$G/streams/CASE/obs/C/o.dat"),
            ("confirmation", 5, "ack", "$G/streams/CASE/obs/C/o.dat")]:
        folder = args.out / case
        lines = trace(folder, args.server, fail, targets[(transaction, label)])
        verify_fault(folder, fail, label, lines)
        if args.oracle:
            cold_recovery(args.oracle, folder, fail, label)
    check_crash(args.out / "before", args, targets, "exchange")
    check_crash(args.out / "after", args, targets, "root")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--exercise"]:
        if sys.argv[4] == "crash":
            crash_exercise(Path(sys.argv[2]), Path(sys.argv[3]))
        else:
            exercise(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4])
    else:
        main()
