#!/usr/bin/env python3
"""Verify the intentional raw Go-store refusal while raw migration is unsupported.

This is a safety regression, *not* an interoperability pass. The program cannot
be pointed at any existing database: it always creates fresh temporary data.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from fetch_oracle import HERE, ORACLE_SHA
from js_cases import js, put, create, durable, fetch, delivery, commit, acked, get
from parity import digest
from wire import LOCAL, check, same, ports


def manifest(base):
    return {str(path.relative_to(base)): digest(path) if path.is_file() else "directory"
            for path in sorted(base.rglob("*"))}


def check_guard(oracle, candidate):
    same(digest(oracle), ORACLE_SHA, "Go reference")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        exe = root / "candidate"
        shutil.copyfile(candidate, exe)
        exe.chmod(0o700)
        check(digest(exe) != ORACLE_SHA, "not a native candidate")
        with js(oracle, root) as c:
            create(c, storage="file")
            durable(c)
            put(c, 1, b"acked")
            put(c, 2, b"\x00unread")
            one = fetch(c)
            delivery(one, body=b"acked", pending=1)
            commit(c, one)
            acked(c, 1, 1)
        store = root / "store"
        before = manifest(store)
        check(any(v != "directory" for v in before.values()), "empty file fixture")
        cmd = [str(exe), "-a", LOCAL, "-p", str(ports(1)[0]), "-js", "-sd", "store"]
        p = subprocess.run(cmd, cwd=root, timeout=4, capture_output=True, stdin=subprocess.DEVNULL)
        check(p.returncode > 0, "expected a normal nonzero exit without opening an unsupported store")
        diagnostic = (p.stdout + p.stderr).decode("utf-8", "replace")
        check("incompatible" in diagnostic.lower() and "store" in diagnostic.lower(), diagnostic)
        same(manifest(store), before, "any file added, removed or changed on refusal")
        with js(oracle, root) as c:
            acked(c, 1, 1)
            get(c, {"seq": 1}, 1, "events.a", b"acked")
            next_ev = fetch(c)
            delivery(next_ev, seq=2, delivered=2, body=b"\x00unread")
            commit(c, next_ev)
            acked(c, 2)
            put(c, 3, b"after")
        return {"case": "unsupported_go_store_refusal", "rust_sha256": digest(exe),
                "reference_sha256": ORACLE_SHA, "exit": p.returncode,
                "unchanged_file_contents": sum(v != "directory" for v in before.values()),
                "no_added_or_removed_paths": True, "go_ack_floor_before_and_after_rejection": 1,
                "go_next_delivery_sequence": 2, "go_next_publish_sequence": 3,
                "raw_interoperability": False}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    p.add_argument("--rust", type=Path, required=True)
    args = p.parse_args()
    print(json.dumps(check_guard(args.go.resolve(), args.rust.resolve()), indent=2))
