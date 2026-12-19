#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check local startup diagnostics separately from the ordinary SDK comparison."""
import argparse
from base64 import b64encode
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import re

from compare import READERS, check, compare, read


def rust_row(row, pid, before):
    check(row["phase"] == "pre_network_replay" and row["pid"] == pid, "wrong replay process")
    check(row["voters"] == [1, 2, 3], "wrong membership")
    through = row["committed"]
    check(row["applied"] == through and through["index"] > 0, "wrong commit watermark")
    check(re.fullmatch(r"[0-9a-f]{64}", row["image_sha256"]), "missing checkpoint digest")
    check(set(row["streams"]) == {"ORDERS"}, "different streams")
    stream = row["streams"]["ORDERS"]
    sample = stream["sample"]
    check(stream["last_seq"] == 5 and sample["seq"] == 1
          and sample["body_b64_sha256"] == sha256(b64encode(b"order-1")).hexdigest(), "stream sample")
    check(set(stream["consumers"]) == set(READERS), "different consumers")
    for name in READERS:
        c = stream["consumers"][name]
        got = [*c["delivered"], *c["ack_floor"], c["num_pending"], c["num_ack_pending"]]
        check(got == before[name], f"{name}: recovered {got}, expected {before[name]}")


def replay_controls(row, pid, positions):
    # Change only copies of the diagnostic in memory. No requests or store writes.
    for change, error in [
        (lambda r: r.update(pid=0), "wrong replay process"),
        (lambda r: r.update(voters=[1, 2]), "wrong membership"),
        (lambda r: r["applied"].update(index=0), "wrong commit watermark"),
        (lambda r: r["streams"]["ORDERS"]["sample"].update(seq=2), "stream sample"),
        (lambda r: r["streams"]["ORDERS"]["consumers"]["WORK"].update(ack_floor=[1, 1]), "WORK:"),
        (lambda r: r["streams"]["ORDERS"]["consumers"]["AUDIT"].update(num_pending=3), "AUDIT:"),
    ]:
        other = deepcopy(row)
        change(other)
        try:
            rust_row(other, pid, positions)
        except ValueError as exc:
            check(error in str(exc), f"wrong failure {exc}")
        else:
            raise ValueError(f"replay evidence control missed {error}")


def inspect(directory):
    result = compare(directory)
    snapshots = [e for e in result["events"] if "positions" in e]
    check(snapshots[4]["bind"] == "resume" and snapshots[3]["positions"] == snapshots[4]["positions"],
          "before and resume disagree")
    before = snapshots[3]["positions"]
    seen, records = [], {}
    for side in ("go", "rust"):
        base = directory / side
        for voter in read(base / "resume-processes.json")["voters"]:
            name, pid = voter["server"], voter["pid"]
            lines = (base / f"resume-{name}.log").read_text().splitlines()
            if side == "go":
                for text in ("Restored 5 messages for stream '$G > ORDERS'",
                             "Recovering 2 consumers for stream - '$G > ORDERS'"):
                    check(sum(line.startswith(f"[{pid}] ") and text in line for line in lines) == 1,
                          f"Go voter {name}: missing {text}")
                seen.append(pid)
            else:
                rows = [json.loads(line) for line in lines if line.startswith("{")]
                check(len(rows) == 1, f"Rust voter {name}: missing or ambiguous local replay")
                row = rows[0]
                rust_row(row, pid, before)
                if name == "A":
                    replay_controls(row, pid, before)
                records[name] = row
    check(len(seen) == len(records) == 3, "missing voters")
    check(len({r["image_sha256"] for r in records.values()}) == 1, "different local checkpoint digests")
    check(all(row["committed"] == records["A"]["committed"] for row in records.values()),
          "commit positions differ in this quiescent fixture")
    return {"run": directory.name, "go_restore_pids": seen, "rust_pre_network": records,
            "sdk_before": before, "controls": 6}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("runs", type=Path, nargs="+")
    ap.add_argument("--out", type=Path, help="new JSON file")
    args = ap.parse_args()
    check(len(set(p.resolve() for p in args.runs)) == len(args.runs), "duplicate run directory")
    summaries = []
    for path in args.runs:
        try:
            summaries.append(inspect(path))
        except (ValueError, KeyError, OSError, TypeError, IndexError) as e:
            raise SystemExit(f"LOCAL REPLAY NOT ESTABLISHED {path}: {e}") from e
        print(f"PASS local evidence {path.name}: Go 3 restore logs, Rust 3 matching pre-network images")
    if args.out:
        with args.out.open("x") as f:
            json.dump(summaries, f, indent=2, sort_keys=True)
            f.write("\n")


if __name__ == "__main__":
    main()
