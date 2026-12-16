#!/usr/bin/env python3
"""Run the baseline and optional extensions against a single build snapshot."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from check_store_guard import check_guard
from fetch_oracle import HERE, ORACLE_SHA
from parity import digest
from wire import check, same


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust", required=True, type=Path)
    parser.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    parser.add_argument("--out", type=Path, default=Path("reports"))
    parser.add_argument("--no-refusal-guard", action="store_true",
                        help="do not require refusal once a Go reader exists")
    args = parser.parse_args()
    candidate, oracle = args.rust.resolve(), args.go.resolve()
    for path in (candidate, oracle):
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"missing or non-executable: {path}")
    if digest(oracle) != ORACLE_SHA:
        parser.error("reference must be the pinned Go release")
    args.out.mkdir(exist_ok=True, parents=True)
    folder = args.out.resolve()
    for name in ("baseline", "extended", "guard", "summary"):
        dest = folder / (name + ".json")
        if dest.exists() or dest.is_symlink():
            parser.error(f"existing report; choose a fresh --out: {dest}")
    with tempfile.TemporaryDirectory() as d:
        snapshot = Path(d) / candidate.name
        shutil.copyfile(candidate, snapshot)
        snapshot.chmod(0o700)
        sha = digest(snapshot)
        if sha == ORACLE_SHA:
            parser.error("candidate is identical to oracle")
        summary = {"rust_sha256": sha, "oracle_sha256": ORACLE_SHA}
        code = 0
        for name, script in (("baseline", "parity.py"), ("extended", "extra.py")):
            path = folder / (name + ".json")
            cmd = [sys.executable, "-B", str(HERE / script), "--rust", str(snapshot),
                   "--go", str(oracle), "--report", str(path)]
            rc = subprocess.run(cmd, stdin=subprocess.DEVNULL).returncode
            check(rc in (0, 1, 2), f"{script} exited unexpectedly with {rc}")
            if not path.is_file():
                raise RuntimeError(f"{script} produced no evidence")
            data = json.loads(path.read_text())
            same(data["mode"], "differential")
            same(data["rust_sha256"], sha)
            same(data["oracle_sha256"], ORACLE_SHA)
            check(data["cases"], "empty suite")
            summary[name] = {"counts": data["counts"], "by_suite": data["by_suite"],
                             "discrepancies": [k for k, v in data["cases"].items() if v["verdict"] != "MATCH"]}
            code = max(code, rc)
        if not args.no_refusal_guard:
            try:
                guard = check_guard(oracle, snapshot)
                same(guard["rust_sha256"], sha)
                summary["store_refusal_guard"] = "verified; not interoperability"
            except Exception as exc:
                guard = {"error": str(exc)}
                summary["store_refusal_guard"] = "failed"
                code = max(1, code)
            (folder / "guard.json").write_text(json.dumps(guard, indent=2) + "\n")
        else:
            summary["store_refusal_guard"] = "not requested"
        summary["exit"] = code
        (folder / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, indent=2))
        return code


if __name__ == "__main__":
    raise SystemExit(main())
