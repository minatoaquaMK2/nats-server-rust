#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Attribute signed RPCs in the original first reads. Reject ambiguous or incomplete attribution."""

import argparse
import re
from dataclasses import dataclass
from pathlib import Path

from timings import (
    audit,
    check,
    observation,
    one,
    rpc_marks,
    score,
    spans,
    trace,
    write,
)

KINDS = {1: "read_index", 2: "forward", 3: "digest_tx", 4: "sign", 5: "digest_rx", 6: "verify"}


@dataclass(frozen=True)
class Span:
    node: str
    pid: int
    ticket: int
    stage: int
    start: int
    ns: int

    def within(self, a, b):
        return a <= self.start and self.start + self.ns <= b

    def measurement(self, bpf):
        row = dict(node=self.node, pid=self.pid, ticket=self.ticket, ns=self.ns)
        if bpf is not None:
            key = (self.pid, self.ticket, self.stage)
            check(key in bpf, f"missing eBPF event {key}")
            check(bpf[key] >= self.ns, f"eBPF span does not enclose process timer {key}")
            row["bpf_ns"] = bpf[key]
        return row


@dataclass(frozen=True)
class Packet:
    side: str
    rpc: int
    serial: int
    size: int
    digest: Span
    signature: Span


def bpf_records(lines):
    first, last, records = 0, 0, {}
    used = set()
    for line in lines:
        if not line.strip() or line.startswith("Attaching "):
            continue
        if line == "R3BPF READY":
            first += 1
        elif line == "R3BPF DONE":
            last += 1
        else:
            m = re.fullmatch(r"R3BPF (\d+) (\d+) ([1-6]) (\d+)", line)
            check(m is not None and first == 1 and last == 0, f"invalid eBPF output {line[:80]}")
            pid, ticket, stage, ns = map(int, m.groups())
            key = pid, ticket, stage
            check(
                min(pid, ticket, ns) > 0 and (pid, ticket) not in used,
                f"duplicate or empty eBPF sample {key}",
            )
            used.add((pid, ticket))
            records[key] = ns
    check(first == last == 1 and records, "incomplete eBPF capture")
    return records


def decode(node, pid, lines):
    costs, frames, used = {}, [], set()
    for line in lines:
        fields = line.split()
        if not fields:
            continue
        if fields[0] == "R3COST":
            proc, ticket, stage, at, ns = map(int, fields[1:])
            check(
                proc == pid and ticket not in costs and stage in KINDS and min(ticket, at, ns) > 0,
                "invalid marker identity",
            )
            costs[ticket] = Span(node, pid, ticket, stage, at, ns)
        if fields[0] != "R3LINK":
            continue
        _, proc, h, s, serial, side, rpc, size = fields
        h, s = int(h), int(s)
        check(
            int(proc) == pid and h in costs and s in costs and h not in used and s not in used,
            "invalid or repeated timing reference",
        )
        digest, sig = costs[h], costs[s]
        check(
            (digest.stage, sig.stage) in ((3, 4), (5, 6))
            and digest.start + digest.ns <= sig.start
            and side in ("request", "response")
            and min(int(rpc), int(serial), int(size)) > 0,
            "bad control timing or direction",
        )
        used.update((h, s))
        frames.append(Packet(side, int(rpc), int(serial), int(size), digest, sig))
    return list(costs.values()), frames


def envelope(stages, label, packet):
    return one(
        (
            (t, t + n)
            for name, node, t, n in stages
            if name == label
            and node == packet.digest.node
            and t <= packet.digest.start
            and packet.signature.start + packet.signature.ns <= t + n
        ),
        f"{label} covering signed frame",
    )


def frames_for(frames, side, serial, a, b, src, dst, bpf, stages):
    selected = [
        f
        for f in frames
        if f.side == side and f.rpc == serial and a <= f.digest.start < b and f.signature.stage in (4, 6)
    ]
    tx = one((f for f in selected if f.signature.stage == 4), "signed " + side)
    rx = one((f for f in selected if f.signature.stage == 6), "verified " + side)
    check(
        (tx.digest.node, rx.digest.node) == (src, dst)
        and (tx.signature.node, rx.signature.node) == (src, dst)
        and (tx.serial, tx.size) == (rx.serial, rx.size)
        and tx.digest.start + tx.digest.ns <= tx.signature.start
        and tx.signature.start + tx.signature.ns <= rx.digest.start
        and rx.digest.start + rx.digest.ns <= rx.signature.start
        and rx.signature.start + rx.signature.ns <= b,
        "frame identity or order",
    )
    rows = [tx.digest, tx.signature, rx.digest, rx.signature]
    values = {KINDS[x.stage]: x.measurement(bpf) for x in rows}
    left = b - a - sum(x.ns for x in rows)
    check(left >= 0, "overlapping frame measurements")
    # The middle span includes queueing on the writer, scheduling, TCP and
    # parsing. Treating this as socket time alone would overstate the network.
    sealing, sealed = envelope(stages, "seal", tx)
    opening, opened = envelope(stages, "open", rx)
    parts = dict(
        before_seal=sealing - a,
        seal=sealed - sealing,
        transit=opening - sealed,
        open=opened - opening,
        after_open=b - opened,
    )
    check(min(parts.values()) >= 0 and sum(parts.values()) == b - a, "interleaved or truncated route leg")
    return dict(serial=tx.serial, size=tx.size, costs=values, other_ns=left, elapsed_ns=parts)


def analyze(call, window, node, leader, costs, frames, rpc, bpf, stages):
    start, duration = window
    check(call["ns"] == duration and duration > 0, "SDK interval")
    end = start + duration
    scopes = [c for c in costs if start <= c.start < end and c.stage in (1, 2)]
    barrier = one((c for c in scopes if c.stage == 1), "ReadIndex")
    check(
        barrier.node == leader and barrier.within(start, end) and barrier.ns <= call["parts_ns"]["quorum"],
        "ReadIndex outside leader or barrier",
    )
    remote = node != leader
    check(len(scopes) == 1 + int(remote), "extra forward or missing scope")
    out = dict(api=call["api"], ns=duration, read_index=barrier.measurement(bpf), rpc=[])
    if remote:
        forward = one((c for c in scopes if c.stage == 2), "forward")
        check(
            forward.node == node
            and forward.within(start, end)
            and barrier.within(forward.start, forward.start + forward.ns),
            "ReadIndex outside forward",
        )
        out["forward"] = forward.measurement(bpf)
    else:
        forward = None

    full = [d for d in call["rpc"] if "ns" in d]
    reads, beats = 0, 0
    signed = verified = hashes = 0
    for d in full:
        kind, seq = d["kind"], d["serial"]
        ticks = {event: t for ty, i, event, _, t in rpc if kind == ty and i == seq and start <= t < end}
        if kind == "heartbeat" and not (
            barrier.start <= ticks["start"] and ticks["done"] <= barrier.start + barrier.ns
        ):
            continue  # a periodic heartbeat outside this ReadIndex
        check(kind in ("read", "heartbeat", "applied"), "unrecognized frame on first read")
        check(ticks["done"] - ticks["start"] == d["ns"], "RPC interval")
        if kind == "read":
            reads += 1
            check(
                forward is not None
                and forward.start <= ticks["start"]
                and ticks["done"] <= forward.start + forward.ns
                and barrier.within(ticks["service"], ticks["handled"]),
                "forward nesting",
            )
        if kind == "heartbeat":
            beats += 1
        src, dst = d["origin"], d["target"]
        req = frames_for(frames, "request", seq, ticks["request"], ticks["dispatch"], src, dst, bpf, stages)
        rep = frames_for(frames, "response", seq, ticks["reply"], ticks["done"], dst, src, bpf, stages)
        for leg in (req, rep):
            signed += leg["costs"]["sign"]["ns"]
            verified += leg["costs"]["verify"]["ns"]
            hashes += sum(leg["costs"][k]["ns"] for k in ("digest_tx", "digest_rx"))
        handler = d["parts_ns"]["handler"]
        out["rpc"].append(
            dict(
                kind=kind,
                id=seq,
                ns=d["ns"],
                handler_ns=handler,
                outside_handler_ns=d["ns"] - handler,
                request=req,
                response=rep,
            )
        )
    check(beats == 1 and reads == int(remote), "ambiguous heartbeat or forwarding")
    # Forward spans also include target resolution and decoding after the
    # oneshot completes. Subtract the nested handler exactly once.
    forward_wire = (
        0
        if forward is None
        else forward.ns
        - one((r["handler_ns"] for r in out["rpc"] if r["kind"] == "read"), "forwarded handler")
    )
    other = duration - barrier.ns - forward_wire
    check(min(other, forward_wire) >= 0, "overlapping ReadIndex and net forwarding")
    out.update(
        sign_ns=signed,
        verify_ns=verified,
        digest_ns=hashes,
        forward_outside_handler_ns=forward_wire,
        other_ns=other,
    )
    return out


def summary(calls, window):
    """Use disjoint elapsed windows. Signature spans are nested work."""
    index = sum(c["read_index"]["ns"] for c in calls)
    fwd = sum(c["forward_outside_handler_ns"] for c in calls)
    outside = window - sum(c["ns"] for c in calls)
    check(outside >= 0 and len(calls) == 3, "SDK call coverage")
    stages = [leg["costs"] for c in calls for rpc in c["rpc"] for leg in (rpc["request"], rpc["response"])]

    def total(field):
        return {
            stage: sum(leg[stage][field] for leg in stages)
            for stage in ("sign", "verify", "digest_tx", "digest_rx")
        }

    parts = dict(
        read_index=index,
        forward_excluding_handler=fwd,
        sdk_and_remaining_work=outside + sum(c["other_ns"] for c in calls),
    )
    check(sum(parts.values()) == window, "elapsed time mismatch")
    out = dict(elapsed_ns=parts, nested_ns=total("ns"), frames=len(stages))
    if "bpf_ns" in calls[0]["read_index"]:
        out["nested_bpf_ns"] = dict(
            total("bpf_ns"),
            read_index=sum(c["read_index"]["bpf_ns"] for c in calls),
            inclusive_forward=sum(c["forward"]["bpf_ns"] for c in calls if "forward" in c),
        )
    return out


def profile(live, rounds, bpf):
    result = score(live)
    check(rounds > 0 and len(result["pairs"]) == rounds, "pair count")
    pairs = []
    for number, pair in enumerate(result["pairs"], 1):
        home = live / f"pair-{number}"
        root = home / "rust"
        audit(root, pair["rust"])
        left = observation(home / "go", pair["go"], False, "read-index")
        right = observation(root, pair["rust"], True, "read-index")
        costs, frames = [], []
        for proc in trace(root / "processes.ndjson"):
            if proc["event"] == "start" and proc["phase"] == "start":
                node = proc["name"]
                rows = (root / f"start-{node}.log").read_text().splitlines()
                cs, fs = decode(node, proc["pid"], rows)
                costs.extend(cs)
                frames.extend(fs)
        marks = list(rpc_marks(root))
        stages = [s for s in spans(root) if s[0] in ("seal", "open")]
        windows = one(
            (
                r["timing_ns"]
                for r in trace(root / "session.ndjson")
                if r.get("event") == "barrier" and r["stage"] == "elected"
            ),
            "first observation",
        )
        calls = [
            analyze(c, w, right["retained"], right["leader"], costs, frames, marks, bpf, stages)
            for c, w in zip(right["calls"], windows, strict=True)
        ]
        pairs.append(
            dict(
                pair=number,
                calls=calls,
                node=right["retained"],
                leader=right["leader"],
                totals=summary(calls, right["release_to_sdk_ns"]),
                go_ns=left["release_to_sdk_ns"],
                rust_ns=right["release_to_sdk_ns"],
            )
        )
    return dict(binaries=result["binaries"], pairs=pairs, bpf_events=len(bpf) if bpf else None)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("live", type=Path)
    p.add_argument("--rounds", type=int, required=True)
    p.add_argument("--save", type=Path, required=True)
    p.add_argument("--bpf", type=Path)
    opts = p.parse_args()
    check(not opts.save.exists(), "choose a fresh output file")
    samples = bpf_records(opts.bpf.read_text().splitlines()) if opts.bpf else None
    data = profile(opts.live, opts.rounds, samples)
    write(opts.save, data)
    for pair in data["pairs"]:
        print("pair", pair["pair"], pair["node"], "->", pair["leader"], "us, inclusive and nested")
        print("window breakdown in ns", pair["totals"])
        for c in pair["calls"]:
            print(
                c["api"],
                "SDK",
                c["ns"] / 1000,
                "ReadIndex",
                c["read_index"]["ns"] / 1000,
                "forward excluding service",
                c["forward_outside_handler_ns"] / 1000,
                "sign",
                c["sign_ns"] / 1000,
                "verify",
                c["verify_ns"] / 1000,
                "digest",
                c["digest_ns"] / 1000,
            )
