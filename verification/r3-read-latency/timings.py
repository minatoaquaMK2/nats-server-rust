#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Partition the original observer interval. Keep diagnostic copies and release samples separate."""
import argparse
from calendar import timegm
from collections import Counter
from datetime import datetime
from pathlib import Path
import re
import statistics
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "r3-leader-transfer"))
from audit import audit, score, check, trace, write

APIS = ["StreamInfo", "ConsumerInfo/WORK", "ConsumerInfo/AUDIT"]


def one(items, label):
    items = list(items)
    check(len(items) == 1, f"{label}: got {len(items)}, need exactly one")
    return items[0]


def stamp(iso):
    check(iso.endswith("Z"), "expected UTC")
    prefix, _, fraction = iso.removesuffix("Z").partition(".")
    check(len(fraction) <= 9, "subnanosecond timestamp")
    seconds = timegm(datetime.fromisoformat(prefix).timetuple())
    return seconds * 10**9 + int(fraction.ljust(9, "0"))


def spans(base):
    for path in base.glob("start-*.log"):
        for line in path.read_text().splitlines():
            if line.startswith("R3TIME "):
                match = re.fullmatch(r"R3TIME (\w+) (\d+) (\d+)", line)
                check(match, "unreadable timing probe")
                yield (match[1], path.stem[-1], int(match[2]), int(match[3]))


def rpc_marks(base):
    for path in base.glob("start-*.log"):
        for line in path.read_text().splitlines():
            if line.startswith("R3RPC "):
                match = re.fullmatch(r"R3RPC (\w+) (\d+) (\w+) (\d+)", line)
                check(match, "unreadable RPC timing probe")
                kind, serial, event, now = match.groups()
                yield kind, int(serial), event, path.stem[-1], int(now)


def rpc_breakdown(marks, start, duration, old, node, leader, preflight=None):
    # This fixture has precisely two live brokers. The leader originates
    # every heartbeat and Applied request. Only its follower can forward.
    events = ("start", "request", "dispatch", "service", "handled", "reply", "done")
    labels = ("prepare", "outbound", "queue", "handler", "encode_reply", "inbound")
    by_request = {}
    for kind, serial, event, who, at in marks:
        if not start <= at < start + duration:
            continue
        group = by_request.setdefault((kind, serial), {})
        check(event in events and event not in group, "duplicate or unknown RPC probe")
        group[event] = (who, at)
    details = []
    for (kind, serial), group in by_request.items():
        if kind == "confirm" and (preflight is None or
                all(t < preflight[0] or t > preflight[1] for _, t in group.values())):
            # local.rs::monitor runs ConfirmQuorum every 250 ms on a different
            # task. Only the old follower preflight can originate this RPC on
            # behalf of the SDK. Preserve unrelated confirms and their times.
            details.append(dict(kind=kind, serial=serial, outside_preflight=group))
            continue
        if kind == "heartbeat" and len(group) < len(events):
            # Periodic heartbeats can straddle the SDK call. Retain the
            # original marks without attributing them to the quorum.
            details.append(dict(kind=kind, serial=serial, partial=group))
            continue
        check(set(group) == set(events), f"incomplete {kind} RPC {serial}")
        if kind == "confirm":
            check(all(preflight[0] <= t <= preflight[1] for _, t in group.values()),
                  "ambiguous confirmation overlaps preflight")
        origin = node if kind in ("read", "forward", "confirm") else leader
        target = group["dispatch"][0]
        check(target != origin and all(group[e][0] == (origin if e in ("start", "request", "done")
              else target) for e in events), "RPC changed peers")
        ticks = [group[e][1] for e in events]
        parts = dict(zip(labels, [y-x for x, y in zip(ticks, ticks[1:])]))
        check(min(parts.values()) >= 0, "reversed RPC time")
        details.append(dict(kind=kind, serial=serial, origin=origin, target=target,
                            ns=ticks[-1]-ticks[0], parts_ns=parts))
    counts = Counter(d["kind"] for d in details if "ns" in d)
    remote = int(node != leader)
    check((counts["read"], counts["forward"], counts["confirm"]) ==
          ((0, remote, remote) if old else (remote, 0, 0)), "extra or missing forwarding")
    check(counts["heartbeat"] >= 1, "missing completed heartbeat")
    return details


def union(intervals):
    elapsed = end = 0
    for a, b in sorted(intervals):
        elapsed += max(0, b - max(a, end))
        end = max(end, b)
    return elapsed


def partition(rows, start, duration, old, node, leader):
    # One local wall clock binds the observations. Use monotonic deltas for
    # durations. Count concurrent persists independently of elapsed time.
    items = [(label, source, at, ns) for label, source, at, ns in rows if start <= at < start + duration]
    counts = Counter(r[0] for r in items)

    def single(label, source):
        actual, at, ns = one([r[1:] for r in items if r[0] == label], label)
        check(actual == source and ns >= 0 and at + ns <= start + duration, f"{label} outside request")
        return ns

    submitted = single("submit", node)
    gate = single("admission", node)
    quorum = single("quorum", node if old else leader)
    work = single("leader", leader)
    applied = single("applied", leader)
    check(counts["peer"] == 2 and counts["follower"] + counts["piggyback"] == 1,
          "missing per-voter applied checks")
    check((counts["write"], counts["append"], counts["save_committed"], counts["persist"],
           counts["image"]) == ((1, 2, 2, 4, 0) if old else (0, 0, 0, 0, 1)),
          f"unexpected persistence or image reads {counts}")
    command = single("write" if old else "image", leader)
    # Before the change the preflight is outside commit_here(). The new
    # ReadIndex is performed inside the single local or forwarded read.
    forward = submitted - gate - work - (quorum if old else 0)
    overhead = work - command - applied - (0 if old else quorum)
    parts = dict(sdk_and_broker=duration-submitted, admission=gate, quorum=quorum,
                 routing=forward, leader_other=overhead, applied=applied,
                 write=command if old else 0, image=0 if old else command)
    check(min(parts.values()) >= 0 and sum(parts.values()) == duration, "invalid accounting")
    storage = [(at, at+ns) for name, _, at, ns in items if name == "persist"]
    work_at = one((at for name, _, at, _ in items if name in ("write", "image")), "operation")
    nested = {key: sum(ns for name, _, _, ns in items if name == key) for key in ("open", "seal")}
    nested["persist_union"] = union((a, min(b, start+duration)) for a, b in storage)
    nested["persist_in_write"] = union((max(a, work_at), min(b, work_at+command)) for a, b in storage)
    return dict(parts_ns=parts, calls=dict(counts), nested_ns=nested,
                overlapping_persists_ns=[b-a for a, b in storage])


def observation(base, info, rust, mode, legacy=False):
    proc = trace(base / "processes.ndjson")
    def point(event, **keys):
        return one((v for v in proc if v["event"] == event and all(v.get(k) == x for k, x in keys.items())),
                   (event, keys))
    end = point("exit", reason="leader")
    release = point("release", stage="before")
    seen = point("observe", stage="elected")
    sockets = [point("socket", stage=s) for s in ("stopped", "elected")]
    barrier = one((v for v in trace(base / "session.ndjson")
                   if v.get("event") == "barrier" and v["stage"] == "elected"), "SDK barrier")
    sdk = stamp(barrier["at"])
    ns = seen["clock"] - end["clock"]
    a, b = release["utc_ns"], seen["utc_ns"]
    check(end["utc_ns"] <= a <= sdk <= b and abs(ns - (b - end["utc_ns"])) < 100_000,
          "observer clock order or skew")
    check(round(ns / 1e6, 3) == info["elapsed_ms"]["exit_to_observation"], "original interval")
    check(not info["transient_reads"] and not info["converging"].get("elected"), "not a first observation")
    ident = info["summary"]
    result = dict(retained=ident["retained"], leader=ident["new"], total_ns=ns,
                  before_release_ns=release["clock"] - end["clock"], sdk_to_observer_ns=b-sdk,
                  release_to_sdk_ns=sdk-a)
    offsets = [r["utc_ns"] - r["clock"] for r in (end, *sockets, release, seen)]
    result["offset_range_ns"] = max(offsets) - min(offsets)
    result["correction_ns"] = ns - result["before_release_ns"] - (b-a)
    check(result["offset_range_ns"] < 100_000, "clock jump")
    rows = list(spans(base))
    marks = list(rpc_marks(base))
    if mode == "release":
        check("timing_ns" not in barrier and not rows and not marks and all("proc" not in r for r in sockets),
              "instrumented sample in release set")
        return result
    if not legacy or any("proc" in r for r in sockets):
        result["sockets"] = [r["proc"] for r in sockets]
        for p, budget in zip(result["sockets"], (result["before_release_ns"], b-sdk)):
            check(p["rows"] > 0 and min(p["match_ns"], p["read_ns"]) >= 0 and
                  p["match_ns"] + p["read_ns"] <= budget + result["offset_range_ns"], "socket timing")
    samples = barrier["timing_ns"]
    check(len(samples) == 3, "expected three SDK calls")
    cursor = a
    calls = []
    for api, (start, duration) in zip(APIS, samples):
        check(cursor <= start and duration > 0 and start + duration <= sdk, "SDK call order")
        cursor = start + duration
        call = dict(api=api, ns=duration)
        if rust:
            call.update(partition(rows, start, duration, mode == "logged", ident["retained"], ident["new"]))
            if not legacy:
                preflight = None
                if mode == "logged" and ident["retained"] != ident["new"]:
                    preflight = one(((t, t+n) for name, _, t, n in rows if name == "quorum"
                                     and start <= t < start+duration), "preflight interval")
                call["rpc"] = rpc_breakdown(marks, start, duration, mode == "logged",
                                            ident["retained"], ident["new"], preflight)
        calls.append(call)
    if rust:
        for name in ["submit", "leader"]:
            check(sum(r[0] == name and a <= r[2] < sdk for r in rows) == 3, f"extra {name}")
    result.update(calls=calls, sdk_other_ns=sdk-a-sum(c["ns"] for c in calls))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("live", type=Path)
    parser.add_argument("--mode", choices=["logged", "read-index", "release"], required=True)
    parser.add_argument("--rounds", type=int, required=True)
    parser.add_argument("--save", type=Path, required=True)
    parser.add_argument("--legacy-probes", action="store_true",
                        help="only for historical diagnostic logs predating RPC timestamps")
    args = parser.parse_args()
    check(not args.legacy_probes or args.mode != "release", "legacy probes in release")
    check(not args.save.exists(), "use a new file")
    results = score(args.live)
    check(len(results["pairs"]) == args.rounds, "wrong pair count")
    rows = []
    rejected = []
    for i, pair in enumerate(results["pairs"], 1):
        base = args.live / f"pair-{i}"
        row = {}
        for side in ("go", "rust"):
            try:
                if side == "rust":
                    audit(base / side, pair[side])
                row[side] = observation(base / side, pair[side], side == "rust", args.mode, args.legacy_probes)
            except ValueError as exc:
                row[side] = None
                rejected.append(dict(pair=i, side=side, reason=str(exc),
                                     observed=pair[side]["elapsed_ms"], errors=pair[side]["transient_reads"]))
                print(f"REJECTED {i} {side} {exc}", file=sys.stderr)
        rows.append(row)
    for side in ["go", "rust"]:
        values = [pair[side]["total_ns"] / 1e6 for pair in rows if pair[side] is not None]
        if len(values) != args.rounds:
            print(f"{side} incomplete first observations {len(values)}/{args.rounds}")
            continue
        print(f"{side} min/median/max ms: {min(values):.3f}/{statistics.median(values):.3f}/{max(values):.3f}")
    write(args.save, dict(mode=args.mode, legacy_probes=args.legacy_probes,
                          binaries=results["binaries"], pairs=rows, rejected=rejected))
    if rejected:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
