#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Inspect Rust spans when Go missed its first view. Never emits a passing comparison."""

import argparse
import json
import subprocess
import sys
import tempfile
from hashlib import sha256
from pathlib import Path

from profile_report import bpf_records, rust_costs
from timings import audit, check, observation, score


def same_json(left, right):
    # A partial background RPC uses tuples in memory and lists on disk.
    # Compare the complete JSON representation, including booleans and types.
    return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(
        right, sort_keys=True, allow_nan=False
    )


def require_go_errors(record, rounds):
    check(record["mode"] == "read-index" and record["legacy_probes"] is False, "require diagnostic mode")
    check(rounds > 0 and len(record["pairs"]) == rounds, "wrong pair count")
    numbers = []
    for row in record["rejected"]:
        check(row["side"] == "go" and row["errors"], "require only failed Go reads")
        check(row["reason"] == "not a first observation", "unrecognized timing rejection")
        numbers.append(row["pair"])
    missing = []
    for n, pair in enumerate(record["pairs"], 1):
        check(pair["rust"] is not None, "incomplete Rust observation")
        if pair["go"] is None:
            missing.append(n)
    check(missing and numbers == missing, "missing or duplicate rejection")


def recover(root, rounds):
    """Reproduce the saved failure with the original scorer. No clients or brokers run."""
    check((root / "exit").read_text().strip() == "1", "expected failed diagnostic run")
    original = (root / "timing.json").read_bytes()
    saved = json.loads(original)
    require_go_errors(saved, rounds)
    check(
        (root / "bin.sha256").read_text().split()[0] == saved["binaries"]["rust"]["sha256"],
        "unexpected Rust binary",
    )
    with tempfile.TemporaryDirectory() as temporary:
        target = Path(temporary) / "replayed.json"
        status = subprocess.run(
            [
                sys.executable,
                "-B",
                Path(__file__).with_name("timings.py"),
                root / "live",
                "--mode",
                "read-index",
                "--rounds",
                str(rounds),
                "--save",
                target,
            ],
            timeout=120,
        )
        check(status.returncode == 1 and target.is_file(), "strict failure did not reproduce")
        check(same_json(json.loads(target.read_bytes()), saved), "timing receipt changed")
    return saved, sha256(original).hexdigest()


def observer(events, errors, status):
    if events is errors is status is None:
        return None, None
    check(None not in (events, errors, status), "provide observer output, stderr and exit together")
    check(not errors.read_bytes() and status.read_text().strip() == "0", "unclean observer")
    raw = events.read_bytes()
    return bpf_records(raw.decode().splitlines()), sha256(raw).hexdigest()


def inspect(root, events, errors, status):
    rounds = int((root / "pairs").read_text())
    saved, receipt = recover(root, rounds)
    bpf, event_hash = observer(events, errors, status)
    result = score(root / "live")
    check(result["binaries"] == saved["binaries"], "changed participants")
    rows = []
    for n, (pair, original) in enumerate(zip(result["pairs"], saved["pairs"], strict=True), 1):
        path = root / "live" / f"pair-{n}" / "rust"
        audit(path, pair["rust"])
        right = observation(path, pair["rust"], True, "read-index")
        check(same_json(right, original["rust"]), "changed Rust first observation")
        rows.append(dict(pair=n, **rust_costs(path, right, bpf)))
    return dict(
        status="INCOMPLETE",
        rejected=saved["rejected"],
        binaries=saved["binaries"],
        timing_sha256=receipt,
        observer_sha256=event_hash,
        bpf_events=len(bpf) if bpf else None,
        rust_diagnostics=rows,
    )


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("results", type=Path)
    p.add_argument("--save", type=Path, required=True)
    p.add_argument("--bpf", type=Path)
    p.add_argument("--stderr", type=Path)
    p.add_argument("--observer-exit", type=Path)
    args = p.parse_args(argv)
    try:
        src = args.results.resolve(strict=True)
        dst = args.save.resolve()
        check(not dst.is_relative_to(src) and not args.save.is_symlink(), "use a new external report")
        data = inspect(src, args.bpf, args.stderr, args.observer_exit)
        with dst.open("x") as f:
            json.dump(data, f, indent=2, sort_keys=True)
            f.write("\n")
    except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.TimeoutExpired) as exc:
        p.error(str(exc))
    print("INCOMPLETE Go first view. Rust diagnostics only. Original verdict retained.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
