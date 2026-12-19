#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the raw, read-only Rust API on fresh synthetic Go v2.15.4 stores."""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import stat
import subprocess
import sys

from compare import timestamp

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "parity"))
from fetch_oracle import COMMIT, ORACLE_SHA, VERSION
from js_cases import ARGS, answer, api, create, put
from wire import check, ports, run, same


def sha(data):
    return hashlib.sha256(data).hexdigest()


def save(path, value):
    with path.open("x") as f:
        json.dump(value, f, sort_keys=True, indent=2)
        f.write("\n")


def manifest(root):
    result = {}
    for path in sorted([root, *root.rglob("*")]):
        st = path.lstat()
        check(stat.S_ISREG(st.st_mode) or stat.S_ISDIR(st.st_mode), f"unexpected {path}")
        result[str(path.relative_to(root))] = {
            "dev": st.st_dev, "ino": st.st_ino, "mode": st.st_mode, "nlink": st.st_nlink,
            "uid": st.st_uid, "gid": st.st_gid, "size": st.st_size,
            "mtime_ns": st.st_mtime_ns, "ctime_ns": st.st_ctime_ns,
            "sha256": sha(path.read_bytes()) if stat.S_ISREG(st.st_mode) else None,
        }
    return result


def publish(c, case, name):
    if case == "named":
        api(c, "STREAM.CREATE." + name, "stream_create",
            {"name": name, "subjects": ["in.orders"], "storage": "file"})
        same(answer(c, "in.orders", b"first"), {"stream": name, "seq": 1})
        return
    opts = {
        "multi": dict(max_bytes=100_000, subjects=["events.*"]),
        "compressed": dict(compression="s2"),
        "expiring": dict(max_age=600_000_000_000),
    }
    create(c, storage="file", **opts.get(case, {}))
    if case == "empty":
        return
    deleted = []
    if case == "multi":
        for i in range(1, 15):
            put(c, i, bytes([i]) * 6000, "events.a" if i % 2 else "events.b")
        deleted = [(i, i % 2 != 0) for i in (1, 2, 5, 8, 10, 14)]
    else:
        # Same first two records as parity/js_cases.py:persistence.
        put(c, 1, b"one")
        put(c, 2, b"\0\xff\r\ntwo", "events.b")
        if case == "holes":
            put(c, 3, b"\x01body\r\n", "events.z",
                header=b"NATS/1.0\r\nX-Tag: fresh\r\nX-Tag: 2\r\n\r\n")
            put(c, 4, b"removed", "events.z")
            put(c, 5, b"last retained", "events.b")
            put(c, 6, b"ends with a deletion")
            deleted = [(2, True), (4, False), (6, True)]
        elif case == "large":
            put(c, 3, bytes(range(256)) * 1024 + b"\x00\xff", "events.a.b",
                header=b"NATS/1.0\r\nTag: 1\r\nTag: 2\r\n\r\n")
            for i in range(4, 36):
                put(c, i, bytes([i, 0, 255]) * i, f"events.n{i % 4}")
            put(c, 36, b"", "events.zero")
            deleted = [(i, True) for i in (5, 6, 7, 17, 33)]
        elif case == "purged":
            same(api(c, "STREAM.PURGE.CASE", "stream_purge")["success"], True)
    for seq, keep in deleted:
        data = api(c, "STREAM.MSG.DELETE.CASE", "stream_msg_delete",
                   {"seq": seq, "no_erase": keep})
        same(data["success"], True)


def expected(go, folder, case):
    with run(go, args=ARGS, directory=folder) as server:
        c = server(no_responders=True)
        same(c.info.get("jetstream"), True)
        name = "ORDERS" if case == "named" else "CASE"
        publish(c, case, name)
        s = api(c, "STREAM.INFO." + name, "stream_info",
                {"deleted_details": True, "subjects_filter": ">"})["state"]
        same(s["consumer_count"], 0)
        messages = []
        for seq in range(max(1, s["first_seq"]), s["last_seq"] + 1):
            if seq in s.get("deleted", []):
                continue
            m = api(c, "STREAM.MSG.GET." + name, "stream_msg_get", {"seq": seq})["message"]
            same(m["seq"], seq)
            body = base64.b64decode(m.get("data", ""), validate=True)
            header = base64.b64decode(m.get("hdrs", ""), validate=True)
            messages.append(dict(seq=seq, subject=m["subject"], time_ns=timestamp(m["time"]),
                                 headers=sha(header), body=sha(body), size=len(body)))
        same(len(messages), s["messages"])
    same(server.process.returncode, 0, "oracle clean shutdown")
    return {"state": s, "messages": messages, "name": name}


def check_trace(trace, reader, root, files, success):
    # All traced filesystem, process and network calls must be accounted for.
    # Reject unexpected calls, including an attempted mutation that failed.
    execs, opened = [], set()
    for line in trace.read_text().splitlines():
        m = re.match(r"^(?:\d+\s+)?(\w+)\((.*)", line)
        check(m is not None, line)
        call, args = m.groups()
        if call == "execve":
            execs.append(args.split('"')[1])
        elif call in {"open", "openat"}:
            check("O_RDONLY" in args and not re.search(
                r"O_(?:RDWR|WRONLY|APPEND|CREAT|TMPFILE|TRUNC)", args), line)
            if re.search(r" = \d+$", args):
                opened.add(args.split('"')[1])
        else:
            check(call in {"stat", "lstat", "statx", "newfstatat", "access", "faccessat",
                           "faccessat2", "readlink", "readlinkat", "getcwd", "exit_group",
                           "exit", "getdents64"}, line)
    same(execs, [str(reader)], "the reader must run alone")
    if success:
        wanted = {str(root / p) for p, attrs in files.items() if attrs["sha256"]}
        same(wanted - opened, set(), "source files missing from read-only opens")


def check_view(got, oracle):
    s, g = got["state"], oracle["state"]
    same(got["name"], oracle["name"])
    same(got["messages"], oracle["messages"], "per-sequence time, subject, headers and body")
    same(s["first_sequence"], g["first_seq"])
    same(s["last_sequence"], g["last_seq"])
    same(s["first_timestamp_nanoseconds"], timestamp(g["first_ts"]))
    same(s["last_timestamp_nanoseconds"], timestamp(g["last_ts"]))
    same(s["live_bytes"], g["bytes"])
    same(s["subject_counts"], g.get("subjects", {}))
    holes = s["deleted_ranges"]
    same(sum(d["last"] - d["first"] + 1 for d in holes), len(g.get("deleted", [])))
    same([i for d in holes for i in range(d["first"], d["last"] + 1)], g.get("deleted", []))


def verify(args, case):
    folder = args.out / case
    folder.mkdir()
    oracle = expected(args.oracle, folder, case)
    save(folder / "oracle.json", oracle)
    root = folder / "store"
    before = manifest(root)
    save(folder / "before.json", before)
    blocks = sum(name.endswith(".blk") for name in before)
    if case == "multi":
        check(blocks > 1, "multi fixture needs more than one block")
    trace = folder / "reader.trace"
    trace_set = "%file,%process,%network,getdents64,fsync,fdatasync,ftruncate,fchmod,fchown,fallocate"
    view = subprocess.run(["strace", "-f", "-qq", "-s", "4096", "-e", "trace=" + trace_set,
                           "-o", trace, args.reader, root], cwd=folder, capture_output=True,
                          stdin=subprocess.DEVNULL, timeout=30)
    (folder / "reader.stdout").write_bytes(view.stdout)
    (folder / "reader.stderr").write_bytes(view.stderr)
    after = manifest(root)
    save(folder / "after.json", after)
    same(before, after, "source after Rust read")
    supported = case not in {"compressed", "expiring"}
    check_trace(trace, args.reader, root, before, supported)
    if supported:
        same(view.returncode, 0, view.stderr)
        check_view(json.loads(view.stdout), oracle)
    else:
        same(view.returncode, 1)
        same(view.stdout, b"")
        check(b"Unsupported(" in view.stderr, view.stderr)
    # The ordinary server must still refuse to take ownership. No PubAck or
    # server-side handoff is claimed by the view comparison above.
    broker = subprocess.run([args.server, "-a", "127.0.0.1", "-p", str(ports(1)[0]), *ARGS],
                            cwd=folder, capture_output=True, stdin=subprocess.DEVNULL, timeout=15)
    (folder / "broker.stderr").write_bytes(broker.stderr)
    final = manifest(root)
    save(folder / "after-guard.json", final)
    same(before, final, "source after ordinary broker refusal")
    check(broker.returncode > 0, "broker unexpectedly started or crashed")
    same(broker.stderr.strip(), b"nats-server: refusing incompatible JetStream data at store: "
         b"the Rust snapshot format cannot read the upstream Go store; choose an empty -sd directory")
    print(case, "matched" if supported else "refused", len(oracle["messages"]), "live,",
          blocks, "blocks,", len(before), "paths unchanged, read-only trace, broker refused",
          flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("oracle", "reader", "server", "out"):
        parser.add_argument("--" + name, required=True, type=lambda p: Path(p).absolute())
    args = parser.parse_args()
    check(platform.system() == "Linux" and platform.machine() == "x86_64",
          "requires Linux amd64 and strace")
    same(sha(args.oracle.read_bytes()), ORACLE_SHA, "pinned official Go executable")
    same(subprocess.check_output([args.oracle, "-v"], text=True).strip(), "nats-server: v" + VERSION)
    for exe in (args.reader, args.server):
        check(os.access(exe, os.X_OK) and sha(exe.read_bytes()) != ORACLE_SHA, "expected Rust executable")
    args.out.mkdir()
    print("oracle", COMMIT, ORACLE_SHA, flush=True)
    for case in ("minimal", "holes", "multi", "large", "empty", "purged", "named",
                 "compressed", "expiring"):
        verify(args, case)


if __name__ == "__main__":
    main()
