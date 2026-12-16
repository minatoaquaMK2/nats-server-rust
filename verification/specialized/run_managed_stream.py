#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the pinned test-only mixed StreamInfo lab without downloading prerequisites."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import signal
import shutil
import subprocess
import tarfile
import tempfile

PID = "0045630c9d65e23d6173642b071d4c5d78d0de87"
FIXTURE_SHA = "ca03796688f7ab646b49b945c5a2e4860a34bdc7a89cf9c6747ab34c7bcdc6ad"
ROOT = "nats-rust-jetstream-managed-info"


def validate_and_unpack(archive: Path, work: Path) -> None:
    with archive.open("rb") as src:
        if hashlib.file_digest(src, "sha256").hexdigest() != FIXTURE_SHA:
            raise ValueError("mixed fixture archive does not match the pinned checkpoint")
    with tarfile.open(archive) as src:
        for item in src.getmembers():
            name = PurePosixPath(item.name)
            if name.is_absolute() or ".." in name.parts or not (item.isfile() or item.isdir()):
                raise ValueError(f"unsupported archive member: {name}")
        for item in src.getmembers():
            dest = work / item.name
            if item.isdir():
                dest.mkdir(parents=True, exist_ok=True)
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                payload = src.extractfile(item)
                if payload is None:
                    raise ValueError(f"missing file bytes for {item.name}")
                with payload, dest.open("xb") as out:
                    shutil.copyfileobj(payload, out)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-archive", type=Path)
    parser.add_argument("--upstream", type=Path)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--report-dir", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.repeat <= 7:
        parser.error("repetitions must be 1–7")
    args.report_dir.mkdir()
    r = {"scope": "pinned, test-only mixed StreamInfo, not default mixed deployment",
         "upstream_commit": PID, "expected_fixture_sha256": FIXTURE_SHA, "status": "blocked"}
    rc = 2
    try:
        if not args.fixture_archive or not args.fixture_archive.is_file():
            r["reason"] = "missing pinned --fixture-archive"
        elif not args.upstream or not args.upstream.is_dir():
            r["reason"] = "missing complete pinned --upstream Git checkout and cached dependencies"
        else:
            with tempfile.TemporaryDirectory(prefix="mixed-stream-info-replay-") as temp:
                work = Path(temp)
                validate_and_unpack(args.fixture_archive, work)
                pin = subprocess.check_output(
                    ["git", "-C", str(args.upstream.resolve()), "rev-parse", "HEAD"],
                    stderr=subprocess.STDOUT, text=True, timeout=10).strip()
                if pin != PID:
                    raise ValueError("upstream checkout does not match pin")
                tag = subprocess.check_output(["go", "version"], text=True, timeout=10).strip()
                if tag != "go version go1.27.5 linux/amd64":
                    r["reason"] = "Go 1.27.5 linux/amd64 required"
                else:
                    cmd = ["bash", str(work / ROOT / "replay-managed-info.sh"), str(args.upstream.resolve()), str(args.repeat)]
                    offline = dict(os.environ, GOTOOLCHAIN="local", GOPROXY="off", GOSUMDB="off", CARGO_NET_OFFLINE="true")
                    with (args.report_dir / "run.log").open("x") as log, subprocess.Popen(
                        cmd, stdout=log, stderr=subprocess.STDOUT, start_new_session=True, env=offline) as proc:
                        try:
                            code = proc.wait(timeout=480 + 120 * args.repeat)
                        except subprocess.TimeoutExpired:
                            try:
                                os.killpg(proc.pid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                            proc.wait()
                            raise
                    if code == 0:
                        r.update(status="passed", log="run.log")
                        rc = 0
                    else:
                        log_path = args.report_dir / "run.log"
                        contents = log_path.read_text(errors="replace")
                        no_cache = any(term in contents for term in (
                            "module lookup disabled by GOPROXY=off", "no matching package named",
                            "attempting to make an HTTP request, but --offline was specified"))
                        r.update(status="blocked" if no_cache else "failed", log="run.log",
                                 reason="required pinned dependencies unavailable offline" if no_cache else "fixture exited nonzero")
                        rc = 2 if no_cache else 1
    except FileNotFoundError as exc:
        r["reason"] = f"missing tool/input: {exc.filename}"
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        r.update(status="failed", reason=str(exc))
        rc = 1
    with (args.report_dir / "summary.json").open("x") as dest:
        json.dump(r, dest, indent=2)
        dest.write("\n")
    print(f"{r['status']}: managed stream INFO; {args.report_dir / 'summary.json'}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
