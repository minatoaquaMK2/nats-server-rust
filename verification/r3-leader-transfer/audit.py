#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Recompute the unchanged oracle comparison, then check the stronger Rust contract."""
import argparse
from calendar import timegm
from datetime import datetime
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "go-r3-failover"))
from receipts import check, score, trace, write

TRANSFER = re.compile(r"R3 leader transfer completed source=(\w+) target=(\w+) "
                      r"previous_term=(\d+) term=(\d+) previous_index=(\d+) applied=(\d+)")


def timestamp(line, pid):
    found = re.match(rf"^\[{pid}\] (.+?) \[INF\] (.*)$", line)
    check(found, f"missing log entry for PID {pid}")
    at = datetime.strptime(found[1], "%Y/%m/%d %H:%M:%S.%f")
    return timegm(at.timetuple()) * 10**9 + at.microsecond * 1000, found[2]


def proof(log, pid, old, new):
    lines = [s for s in log.splitlines() if any(x in s for x in
             ("Initiating Shutdown...", "R3 leader transfer", "Server Exiting.."))]
    check(len(lines) == 3, "expected exactly one pre-exit transfer")
    start, message = timestamp(lines[0], pid)
    finish, text = timestamp(lines[1], pid)
    end, last = timestamp(lines[2], pid)
    check(message == "Initiating Shutdown..." and last == "Server Exiting.." and
          start <= finish <= end and finish - start < 3_000_000_000 and end - start < 8_000_000_000,
          "handoff order or deadline")
    match = TRANSFER.fullmatch(text)
    check(match and (match[1], match[2]) == (old, new) and old != new, "transfer target differs from SDK")
    prev, term, before, applied = map(int, match.groups()[2:])
    check(0 < prev < term and 0 < before < applied, "new leader must commit a later entry in a new term")
    return dict(start=start, confirmed=finish, end=end, old=old, target=new,
                terms=[prev, term], indices=[before, applied], transfer_ms=(finish - start) / 1e6)


def first_read(rust):
    # All read-error events including successful resamples are retained by score().
    check(not rust["transient_reads"], f"Rust read errors: {rust['transient_reads']}")
    check(not rust["converging"].get("elected"), "first post-exit view did not already agree")
    new = rust["summary"]["new"]
    check(rust["leaders"]["elected"] == [new, new, new], "stream and both consumers must agree")


def audit(base, item):
    first_read(item)
    summary = item["summary"]
    old = summary["old"]
    sent, exited = [r for r in trace(base / "processes.ndjson") if r.get("reason") == "leader"]
    detail = proof((base / f"start-{old}.log").read_text(), sent["pid"], old, summary["new"])
    check(sent["utc_ns"] <= detail["start"] and detail["end"] <= exited["utc_ns"]
          and item["elapsed_ms"]["term_to_exit"] < 8000, "PID, signal or exit chronology")
    return detail


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("output", type=Path, help="original go-r3-failover collection directory")
    ap.add_argument("--rounds", type=int, default=6)
    ap.add_argument("--save", type=Path)
    args = ap.parse_args()
    result = score(args.output)
    check(args.rounds > 0 and len(result["pairs"]) == args.rounds, "wrong number of pairs")
    for n, pair in enumerate(result["pairs"], 1):
        path = args.output / f"pair-{n}" / "rust"
        row = pair["rust"]["transfer"] = audit(path, pair["rust"])
        print(f"{n} {row['old']}->{row['target']} {row['terms']} {row['indices']} "
              f"{row['transfer_ms']:.3f} ms, Go read errors {len(pair['go']['transient_reads'])}")
    if args.save:
        check(not args.save.exists(), "use a new results path")
        write(args.save, result)
    print(f"PASS {args.rounds} transfers before exit, zero Rust read errors, first post-exit views ready")


if __name__ == "__main__":
    main()
