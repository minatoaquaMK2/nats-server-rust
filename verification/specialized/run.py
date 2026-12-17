#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Opt-in ordinary loopback checks; no downloads, tool builds, or proof replay."""
from __future__ import annotations

import argparse
import importlib.metadata
import json
from pathlib import Path
import os
import signal
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROFILES = {
    "subject-client": ("subject_client.py", ("go", "rust"), "Go↔Rust Core subject integration, not theorem coverage"),
    "go-consumer-control": ("go_consumer_info.py", ("go",), "Go-only R3 reference, not live mixed interoperability"),
    "replica-failover-compare": ("replica_failover_compare.py", ("go", "rust", "openraft", "keygen"),
                                 "Stock Go vs explicit OpenRaft client flow; ordinary Rust gap remains"),
    "openraft-r3": ("test_full.py", ("openraft", "keygen"), "Separate opt-in Rust-only R3 lab"),
    "openraft-lifetime": ("lifetime_storage.py", ("openraft", "keygen"), "Separate Rust-only reply and storage lifecycle lab"),
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=PROFILES)
    for binary in ("go", "rust", "openraft", "keygen"):
        parser.add_argument(f"--{binary}", type=Path)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--report-dir", required=True, type=Path)
    args = parser.parse_args()
    if not 1 <= args.repeat <= 10:
        parser.error("repetitions must be between 1 and 10")
    script, keys, scope = PROFILES[args.profile]
    args.report_dir.mkdir(parents=False)
    target = (args.report_dir / "raw.json").resolve()
    summary = args.report_dir / "summary.json"
    rc = 2
    state = {"profile": args.profile, "scope": scope, "status": "blocked"}
    try:
        try:
            client = importlib.metadata.version("nats-py")
        except importlib.metadata.PackageNotFoundError:
            client = None
        if client != "2.17.0":
            state["reason"] = "explicit nats-py==2.17.0 environment required"
        else:
            options = {k: getattr(args, k) for k in keys}
            missing = [k for k, v in options.items() if not v or not v.is_file() or not os.access(v, os.X_OK)]
            if missing:
                state["reason"] = "missing executable arguments: " + ", ".join("--" + k for k in missing)
            else:
                binaries = {k: str(v.resolve(strict=True)) for k, v in options.items()}
                command = [sys.executable, "-B", str(HERE / script), "--repeat", str(args.repeat)]
                if args.profile in {"subject-client", "replica-failover-compare"}:
                    command += [option for key in keys for option in (f"--{key}", binaries[key])]
                    command += ["--report", str(target)]
                elif args.profile == "go-consumer-control":
                    command += [binaries["go"], str(target)]
                else:
                    command += [binaries["openraft"], binaries["keygen"], "--report", str(target)]
                with (args.report_dir / "run.log").open("x") as log:
                    with subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True) as proc:
                        try:
                            code = proc.wait(timeout=180 * args.repeat)
                        except subprocess.TimeoutExpired:
                            try:
                                os.killpg(proc.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                            proc.wait()
                            raise
                raw_available = False
                if target.is_file():
                    try:
                        raw_available = isinstance(json.loads(target.read_text()), dict)
                    except ValueError:
                        pass
                rc = 0 if code == 0 and raw_available else 1
                state.update(status="passed" if rc == 0 else "failed",
                             raw_report="raw.json" if raw_available else None, log="run.log")
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        rc = 1
        state.update(status="failed", reason=str(exc))
    with summary.open("x") as report:
        json.dump(state, report, indent=2)
        report.write("\n")
    print(f"{state['status']}: {args.profile}; {summary}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
