#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replay every reader-pair prefix on the Linux OpenRaft store in disposable directories."""
import argparse
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import tempfile

from check import HERE, COUNT, ROOT, check, copy_project, digest, save, source_hashes

TESTS = "experiments/openraft/src/native/enrolled/tests.rs"
NAME = "r3_durable_two_readers_replay_only_the_committed_pair"
TEST = ["cargo", "test", "--offline", "--locked", "--manifest-path", "experiments/openraft/Cargo.toml",
        "-p", "nats-openraft-apply", "--features", "local-enrollment", "--lib", "--", NAME,
        "--nocapture", "--test-threads=1"]


def read_prefixes(log):
    check(re.search(r"test result: ok\. 1 passed; 0 failed; 0 ignored;", log), "missing Linux test")
    rows = []
    for line in log.splitlines():
        if "R3_PREFIX " not in line:
            continue
        data = json.loads(line.split("R3_PREFIX ", 1)[1])
        key = list(divmod(len(rows), 2 * COUNT + 1))
        check(data["key"] == key and data["through"] == 3 + COUNT + sum(key)
              and data["last"] == 3 + 5 * COUNT, "wrong prefix or log length")
        pair = []
        for name in ("WORK", "AUDIT"):
            v = data["consumers"][name]
            pair.append([*v["delivered"], *v["ack_floor"], v["num_pending"], v["num_ack_pending"]])
        rows.append({"key": key, "rows": pair})
    check(len(rows) == (2 * COUNT + 1)**2, "missing committed prefix")
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True, help="new output directory")
    opts = ap.parse_args()
    if platform.system() != "Linux" or os.getuid() == 0:
        print("BLOCKED: run as an unprivileged user on Linux")
        return 2
    os.umask(0o077)
    out = opts.out.resolve()
    check(not out.is_relative_to(ROOT), "choose an output outside the source tree")
    out.mkdir(parents=True)
    with tempfile.TemporaryDirectory(prefix="r3-prefix-") as scratch:
        root = Path(scratch)
        copy_project(root, probe=False)
        initial = source_hashes(root)
        check(initial == source_hashes(ROOT), "scratch source mismatch")
        file = root / TESTS
        fragment = HERE / "committed.rs"
        check(NAME not in file.read_text(), "duplicate test name")
        save(out / "input.json", {"command": TEST, "sources": initial,
                                  "committed.rs": digest(fragment)})
        with file.open("ab") as f:
            f.write(b"\n" + fragment.read_bytes())
        log = out / "disk.log"
        with log.open("wb") as f:
            result = subprocess.run(TEST, cwd=root, stdout=f, stderr=subprocess.STDOUT, timeout=900)
        check(result.returncode == 0, f"cargo exit {result.returncode}, see {log}")
        rows = read_prefixes(log.read_text())
        check(initial == source_hashes(ROOT), "input changed during disk check")
        save(out / "prefixes.json", rows)
        print(f"PASS {len(rows)} disk reopens with independently chosen commit watermarks")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
