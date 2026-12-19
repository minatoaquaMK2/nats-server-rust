#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise commit order, disk errors and interrupted writes on synthetic sealed Go stores."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

from direct import (ONE, TWO, THREE, STORE, arguments, check, configure, create_stream, digest,
                    identify, manifest, protected, put, read_wire, refused, run, same, save, transition)
from handoff import command
from write_order import TRACE, UNAVAILABLE, CommitInterrupted
from js_cases import answer

ID = b"NATS/1.0\r\nNats-Msg-Id: third\r\n\r\n"
LAST = (THREE[0], THREE[1], ID)
BLOCK = str(STORE / "msgs/1.blk")


def prepare(folder, oracle):
    folder.mkdir(mode=0o700)
    root = folder / "store"
    flags = ["-js", "-sd", str(root)]
    with run(oracle, args=flags, directory=folder) as go:
        save(folder / "go.json", identify(go, oracle, flags))
        create_stream(go(no_responders=True), [ONE, TWO])
    same(go.process.returncode, 0)
    pin = digest(manifest(root))
    transition(root, True)
    configure(folder, pin)
    save(folder / "sealed.json", protected(root))
    return pin


def syntax(folder, broker):
    folder.mkdir(mode=0o700)
    store = folder / "store"
    flags = configure(folder, "ab" * 32, 1)
    command([broker, *flags, "-t"], folder, "syntax", trace=True)
    check(not store.exists(), "validation initialized storage")
    for line in (folder / "syntax.trace").read_text().splitlines():
        if "execve(" in line:
            continue
        check(str(store) not in line, line)
        check(not re.search(r"O_(?:WRONLY|RDWR|CREAT|TRUNC|TMPFILE|APPEND)", line), line)
        check(not re.search(r"\b(?:bind|listen|connect|mkdir\w*|rename\w*|creat|unlink\w*|"
                            r"(?:f|l)?(?:chmod|chown)\w*|truncate|ftruncate|fsync|fdatasync|"
                            r"(?:sym)?link\w*|rmdir|utime\w*)\(", line), line)
    print("PASS takeover -t, no storage access or listener", flush=True)


def exercise(exe, folder, pin, mode):
    flags = ["-c", str(folder / (pin + ".conf"))]
    try:
        with run(exe, args=flags, directory=folder) as child:
            process = identify(child, exe, flags)
            c = child(no_responders=True)
            if mode == "control":
                put(c, 3, THREE[1], THREE[0], ID)
            elif mode == "error":
                same(answer(c, THREE[0], THREE[1], ID), UNAVAILABLE)
                same(answer(c, THREE[0], THREE[1], ID), UNAVAILABLE)
                same(answer(c, "$JS.API.STREAM.INFO.CASE"), UNAVAILABLE)
            elif mode == "crash":
                try:
                    response = c.request(THREE[0], THREE[1], ID)
                except (EOFError, ConnectionResetError):
                    same(child.process.wait(timeout=5), -signal.SIGKILL)
                    raise CommitInterrupted
                raise AssertionError(f"early response {response!r}")
            else:
                raise ValueError(mode)
    except CommitInterrupted:
        same(mode, "crash")
    process["rc"] = same(child.process.returncode, -signal.SIGKILL if mode == "crash" else 0)
    print(json.dumps(process))


def trace(folder, args, mode, injection=""):
    pin = prepare(folder, args.oracle)
    path = folder / "io.trace"
    cmd = ["strace", "-f", "-qq", "-y", "-s", "320", "-o", str(path), "-e",
           "trace=" + TRACE + ",fcntl,fchmod,unlinkat"]
    if injection:
        cmd.extend(["-e", "inject=" + injection])
    cmd.extend([sys.executable, "-B", str(Path(__file__).absolute()), "--exercise",
                str(args.server), str(folder), pin, mode])
    p = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                       timeout=45, cwd=folder, env=dict(os.environ, TOKIO_WORKER_THREADS="1"))
    save(folder / "run.json", dict(argv=cmd, rc=p.returncode, stdout=p.stdout, stderr=p.stderr))
    same(p.returncode, 0, p.stderr)
    lines = path.read_text().splitlines()
    same([s.split('"')[1] for s in lines if re.search(r"\bexecve(?:at)?\(", s)],
         [sys.executable, str(args.server)])
    ack = [i for i, s in enumerate(lines) if "MSG _INBOX.parity" in s and r'\"seq\":3' in s]
    same(len(ack), int(mode == "control"), "no success on crash or failure")
    if mode == "error":
        failures = [line for line in lines if "(INJECTED)" in line]
        same(len(failures), 1, failures)
        check("EIO" in failures[0], failures)
        check(any("10077" in s and "MSG _INBOX." in s for s in lines), "expected a negative response")
    if mode == "crash":
        check(any("killed by SIGKILL" in line for line in lines), "missing crash")
    return lines, ack


def targets(folder, args):
    lines, ack = trace(folder, args, "control")
    root = folder / "store"
    files = protected(root)
    same(set(files), set(json.loads((folder / "sealed.json").read_text())))
    counts, rules, events = {}, {}, []
    staged_modes, staged_syncs, acquired = {}, set(), set()
    for i, line in enumerate(lines):
        m = re.match(r"^(\d+)\s+(fsync|renameat2|fchmod|fcntl)\(\d+<([^>]+)>", line)
        if not m:
            continue
        thread, call, entry = m.groups()
        key = (thread, call)
        counts[key] = counts.get(key, 0) + 1
        rule = f"{call}:error=EIO:when={counts[key]}"
        if entry != str(root) and not entry.startswith(str(root) + "/"):
            continue
        if call == "renameat2":
            check('"jetstream", RENAME_EXCHANGE' in line and line.endswith("= 0"), line)
            same(set(staged_modes), staged_syncs)
            same({k for k, v in staged_modes.items() if v == 0o400}, acquired)
            same(len(staged_modes), len(files)-1)
            rules["exchange"] = rule
            events.append([i, "exchange"])
        elif entry == str(root) and call == "fsync":
            same(line.endswith("= 0"), True)
            name = "sync-root" if "sync-root" not in rules else "sync-cleanup"
            rules[name] = rule
            events.append([i, name])
        elif entry.startswith(str(root / "nats-write-pending-")) and "exchange" not in rules:
            key = "/".join(Path(entry).relative_to(root).parts[1:])
            if call == "fchmod":
                mode = int(re.search(r", (0[0-7]+)\) += 0$", line)[1], 8)
                same(mode, 0o400 if files["jetstream" + ("/" + key if key else "")]["sha256"] else 0o500)
                staged_modes[key] = mode
            elif call == "fsync":
                check(line.endswith("= 0"), line)
                if key in staged_modes:
                    staged_syncs.add(key)
                    if not key:
                        rules["sync-sealed"] = rule
                elif key.endswith("msgs/1.blk"):
                    rules["sync-block"] = rule
            elif call == "fcntl" and "F_SETLEASE" in line:
                check("F_RDLCK" in line and line.endswith("= 0"), line)
                acquired.add(key)
        elif call == "fchmod":
            check(entry.startswith(str(root / "nats-write-pending-")), line)
    same([n for _, n in events], ["exchange", "sync-root", "sync-cleanup"])
    check(events[-1][0] < ack[0], "early PubAck")
    same(set(rules), {"sync-block", "sync-sealed", "exchange", "sync-root", "sync-cleanup"})
    save(folder / "timeline.json", dict(rules=rules, events=events, ack=ack, sealed=staged_modes))
    print("PASS sealed and leased generation, exchange, root sync, cleanup, root sync, PubAck", flush=True)
    return rules
def fault(folder, args, label, mode, rule):
    if mode == "crash":
        rule = rule.replace("error=EIO", "error=EINTR:signal=SIGKILL")
    lines, _ = trace(folder, args, mode, rule)
    root = folder / "store"
    before = json.loads((folder / "sealed.json").read_text())
    after = manifest(root)
    save(folder / "after.json", after)
    switched = label in ("sync-root", "sync-cleanup")
    same(sum("RENAME_EXCHANGE" in s and s.endswith("= 0") for s in lines), int(switched))
    same(after["."]["ino"], before["."]["ino"])
    active = {p: item for p, item in after.items() if p == "." or p.startswith("jetstream")}
    same(set(active), set(before))
    if not switched:
        same({p: active[p] for p in active if p != "."}, {p: before[p] for p in before if p != "."})
    else:
        check((root / BLOCK).read_bytes()[:-8].endswith(ID + THREE[1]), "expected third record")
    pending = [p for p in root.iterdir() if p.name != "jetstream"]
    expect_pending = label == "sync-root" or (mode == "crash" and label == "exchange")
    same(len(pending), int(expect_pending), f"{label} pending directories")
    cfg = configure(folder, digest(active))
    if expect_pending:
        check(pending[0].name.startswith("nats-write-pending-"), str(pending))
        refused(args.server, cfg, root, [], "unexpected entry in store")
        refused(args.server, ["-js", "-sd", str(root)], root, [], "refusing")
        same(manifest(root), after)
    else:
        with run(args.server, args=cfg, directory=folder) as child:
            c = child(no_responders=True)
            read_wire(c, [ONE, TWO, LAST] if switched else [ONE, TWO])
            put(c, 3, THREE[1], THREE[0], ID, duplicate=switched)
            read_wire(c, [ONE, TWO, LAST])
        same(child.process.returncode, 0)
        protected(root)
    print("PASS", mode, label, "old/new", 3 if switched else 2,
          "pending refused" if expect_pending else "same-ID retry at 3", flush=True)


def main():
    args = arguments()
    check(os.geteuid() != 0, "unprivileged test required")
    syntax(args.out / "validation", args.server)
    rules = targets(args.out / "control", args)
    for label in ("sync-block", "sync-sealed", "exchange", "sync-root", "sync-cleanup"):
        fault(args.out / label, args, label, "error", rules[label])
    for label in ("exchange", "sync-cleanup"):
        fault(args.out / ("crash-" + label), args, label, "crash", rules[label])


if __name__ == "__main__":
    if sys.argv[1:2] == ["--exercise"]:
        exercise(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4], sys.argv[5])
    else:
        main()
