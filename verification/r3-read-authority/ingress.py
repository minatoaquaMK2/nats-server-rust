#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compile a deterministic test alongside the actual enrollment worker in scratch."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from dependency import HERE, ROOT
from oracle import require, write


def check(out, quick=False):
    with tempfile.TemporaryDirectory(prefix="r3-ingress-") as td:
        src = Path(td) / "src"
        shutil.copytree(ROOT, src, ignore=shutil.ignore_patterns(".git", "target", "__pycache__", "local", ".venv*"))
        module = src / "src/replica_ingress/admission_tests.rs"
        module.write_text(module.read_text() + "\n" + (HERE / "ingress.rs").read_text())
        worker = src / "src/replica_ingress.rs"
        original = worker.read_text()
        line = "reject = rx.len();"
        require(original.count(line) == 1, "review rejection boundary")
        name = "replica_ingress::admission_tests::info_serialization_and_failure_boundary"
        args = ["cargo", "test", "--locked", "--offline", "--lib", name, "--", "--exact", "--test-threads=1"]
        write(out / "command.json", args)
        env = dict(os.environ, CARGO_TARGET_DIR=str(Path(td) / "target"), CARGO_INCREMENTAL="0",
                   CARGO_PROFILE_DEV_DEBUG="0", CARGO_NET_OFFLINE="true")
        for tag in (["clean"] if quick else ["clean", "carry", "restored"]):
            worker.write_text(original.replace(line, "reject = 0;") if tag == "carry" else original)
            log = out / (tag + ".log")
            with log.open("xb") as f:
                p = subprocess.run(args, cwd=src, env=env, stdout=f, stderr=subprocess.STDOUT, timeout=600)
            raw = log.read_text()
            if tag == "carry":
                require(p.returncode == 101 and f"test {name} ... FAILED" in raw and "assertion" in raw,
                        "missing rejection control")
            else:
                require(p.returncode == 0 and f"test {name} ... ok" in raw, f"see {log}")
            print(tag, p.returncode, flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    os.umask(0o077)
    args.out.mkdir(parents=True)
    check(args.out.resolve(), args.quick)
