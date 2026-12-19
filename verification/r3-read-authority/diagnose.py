#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Count shared ReadIndex decisions, separately from stock broker observations."""
from collections import Counter
import difflib
import json
import os
from pathlib import Path
import platform
import argparse
import subprocess
import tempfile
import time

from dependency import build, copy_sources, QUEUE
from live import NODES, METHODS, Trial, configs
from oracle import digest, prepare, require, write
from score import check_info

PLAN = (("serial", 0), ("burst", 0), ("burst", 1), ("burst", 2), ("serial", 1),
        ("spread", 0), ("spread", 0), ("spread", 0))
WIDTH = 16


def instrument(src, dep, out):
    # No identifiers are carried by network frames or by the public API.
    # Keep probes on the leader and in the application queue only.
    changes = []

    def patch(root, path, edits):
        file = root / path
        original = file.read_text()
        code = original
        for before, after in edits:
            require(code.count(before) == 1, f"review {path} marker {before}")
            code = code.replace(before, after)
        file.write_text(code)
        changes.extend(difflib.unified_diff(original.splitlines(True), code.splitlines(True),
                                            "original/" + str(path), "observed/" + str(path)))

    here = "let read = read_index(raft).await.map(position);"
    patch(src, "experiments/openraft/src/r3/metadata.rs", [
        (here, 'eprintln!("RQ begin");\n        ' + here + '\n        eprintln!("RQ end {}", read.is_some());')])
    # A broadcast creates a round, but each per-peer watch channel can
    # coalesce it. Observe both sides and the existing signed route enqueue.
    create = "let round = lh.leader.next_heartbeat_round();"
    patch(dep / "src", "core/raft_core.rs", [
        (create, create + '\n        eprintln!("RQ broadcast {} {}", round, bypass_min_interval);')])
    dispatch = "let reply = send.send(&heartbeat).await;"
    patch(dep / "src", "core/heartbeat/worker.rs", [
        (dispatch, 'eprintln!("RQ dispatch {} {}", heartbeat.time.heartbeat_round, self.target);\n'
                   '            ' + dispatch)])
    submit = "routes.send_control(&peer, &data)?;"
    patch(src, "experiments/openraft/src/r3/route_rpc.rs", [
        (submit, submit + '\n        if heartbeat.is_some() { eprintln!("RQ route {}", id); }')])
    push = "self.reads.insert(key, pending_read);"
    tick = "while let Some((key, _)) = self.reads.first_key_value() {"
    pop = "let sequence = key.sequence;"
    patch(dep / "src", QUEUE, [
        (push, 'eprintln!("RQ push {}", sequence);\n        ' + push),
        (tick, 'static BATCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);\n'
               '        let batch = BATCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed);\n        ' + tick),
        (pop, pop + '\n            eprintln!("RQ drain {} {} {} {} {}", sequence, batch, '
                    'key.min_quorum_acked_at.heartbeat_round, quorum_acked_at.heartbeat_round, '
                    'key.min_quorum_acked_at < quorum_acked_at);')])
    (out / "instrumentation.patch").write_text("".join(changes))


def exercise(out, binary, sdk):
    out.mkdir()
    with tempfile.TemporaryDirectory(prefix="read-wave-") as td:
        root = Path(td).resolve()
        (root / "home").mkdir(mode=0o700)
        ports = configs(root)
        write(out / "configs.json", {n: (root / n / "server.conf").read_text() for n in NODES})
        with (out / "events.jsonl").open("x") as log:
            g = Trial(root, out, binary, sdk, ports, log)
            g.sdk = [str(sdk), *map(str, ports[:3])]
            try:
                g.start_all("start")
                with g.sessions():
                    g.call("init", "A", "setup")
                    time.sleep(2)
                    leader = g.call("ready", "A", "stream")["cluster"]["leader"]
                    nodes = [leader, *sorted(set(NODES) - {leader})]
                    require(len(nodes) == 3, "missing leader")
                    for i, (kind, target) in enumerate(PLAN):
                        g.call(str(i), nodes[target], kind)
                    # Allow later periodic rounds to bound the last dispatch.
                    time.sleep(1)
            finally:
                g.stop(list(g.procs), "cleanup")


def read_trace(lines, size):
    # Inputs are ordered records on one server's stderr. No comparison of wall
    # clocks across servers. Other ReadIndex users can add extra queue drains.
    entries = [line.split()[1:] for line in lines if line.startswith("RQ ")]
    dispatch = [(int(e[1]), e[2]) for e in entries if e[0] == "dispatch"]
    peers = {p for _, p in dispatch}
    require(len(peers) == 2 and len(set(dispatch)) == len(dispatch), "ambiguous heartbeat epoch")
    last = min(max(r for r, p in dispatch if p == peer) for peer in peers)
    submitted = [e[1] for e in entries if e[0] == "route"]
    require(len(submitted) == len(set(submitted)), "duplicate route ID")
    starts = [i for i, e in enumerate(entries) if e == ["begin"]]
    ends = [i for i, e in enumerate(entries) if e[:1] == ["end"]]
    require(len(starts) == len(ends) and len(starts) >= size + 1, "incomplete INFO trace")
    require(all(entries[i] == ["end", "true"] for i in ends[-size:]), "failed INFO barrier")
    # The fixture's own setup may inspect a durable. Its last ready StreamInfo
    # must finish before the first measured call.
    starts, ends = starts[-size:], ends[-size-1:]
    require(ends[0] < starts[0], "setup overlap")
    ends = ends[1:]
    results = []
    for wave, (kind, target) in enumerate(PLAN):
        i = WIDTH * wave
        j = i + WIDTH - 1
        require(not i or ends[i-1] < starts[i], "overlapping waves")
        window = entries[starts[i]:ends[j]+1]
        broadcast = {int(e[1]) for e in window if e[0] == "broadcast" and e[2] == "true"}
        require(broadcast and max(broadcast) < last, "unbounded last heartbeat")
        dispatched = sum(r in broadcast for r, p in dispatch)
        routes = sum(e[0] == "route" for e in window)
        active = peak = 0
        pushed, drained = set(), {}
        for row in window:
            if row[0] == "begin":
                active += 1
                peak = max(peak, active)
            elif row[0] == "end":
                active -= 1
                require(active >= 0, "unpaired end")
            elif row[0] == "push":
                require(row[1] not in pushed, "duplicate ticket")
                pushed.add(row[1])
            elif row[0] == "drain":
                _, seq, batch, _, _, strict = row
                require(strict == "true" and seq not in drained, "invalid queue release")
                if seq in pushed:
                    drained[seq] = batch
            elif row[0] in ("broadcast", "dispatch", "route"):
                continue
            else:
                raise ValueError(row)
        require(active == 0 and len(drained) >= WIDTH, "missing queued INFO")
        require(sum(e[0] == "begin" for e in window) == sum(e[0] == "end" for e in window) == WIDTH,
                "extra or missing INFO marker")
        if kind == "serial":
            require(peak == 1, "overlapping serial calls")
        batches = Counter(drained.values())
        # All measured calls completed through this queue. Even attributing
        # every distinct release to INFO leaves at least this many shared ones.
        shared = max(0, WIDTH - len(batches))
        require(kind != "serial" or (shared == 0 and len(batches) >= WIDTH), "serial proof reuse")
        results.append(dict(kind=kind, target=target, calls=WIDTH, max_pending_info=peak,
                            immediate_rounds=len(broadcast), peer_dispatches=dispatched,
                            coalesced_peer_events=2*len(broadcast)-dispatched, route_enqueues_in_window=routes,
                            queue_releases=len(drained), distinct_drains=len(batches),
                            extra_releases=len(drained)-WIDTH, shared_lower_bound=shared))
    return results


def inspect(out, traced, go=False):
    rows = [json.loads(s) for s in (out / "events.jsonl").read_text().splitlines()]
    calls = [e for e in rows if e["event"] == "sdk"]
    require(len(calls) == 2 + len(PLAN) and calls[0]["info"]["seq"] == 1, "setup")
    leader = check_info(calls[1], False)
    nodes = [leader, *sorted(set(NODES) - {leader})]
    identities = {m: set() for m in METHODS}
    leaders = {"stream": leader}
    servers = {e["node"]: e["server"] for e in calls}
    require(len(set(servers.values())) == 3, "expected three distinct servers")
    for i, (kind, target) in enumerate(PLAN):
        e = calls[i+2]
        require((e["stage"], e["method"], e["node"]) == (str(i), kind, nodes[target]), "schedule")
        results = e["info"]
        require(len(results) == WIDTH and len({v["socket"] for v in results}) == WIDTH, "session count")
        for j, v in enumerate(results):
            node = NODES[j % 3] if kind == "spread" else e["node"]
            require(v["origin"] == node and v["server"] == servers[node]
                    and v["sent"] == 1 and v["method"] == METHODS[j % 2],
                    "unexpected endpoint, request or retry")
            observed = check_info(dict(v, stage=e["stage"], node=e["node"]), False)
            require(observed in NODES and observed == leaders.setdefault(v["method"], observed)
                    and (go or observed == leader), "wrong or changed group leader")
            identities[v["method"]].add(v["info"]["created"])
            if j and kind == "serial":
                require(results[j-1]["stop"] <= v["start"], "serial overlap")
    require(all(len(v) == 1 for v in identities.values()), "asset replaced")
    summary = dict(leaders=leaders, calls=WIDTH*len(PLAN))
    if traced:
        lines = (out / f"start-{leader}.log").read_text().splitlines()
        summary["waves"] = read_trace(lines, summary["calls"])
    return summary


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("oracle", type=Path)
    ap.add_argument("rust", type=Path)
    ap.add_argument("out", type=Path)
    args = ap.parse_args()
    require(platform.system() == "Linux" and os.getuid() != 0, "disposable unprivileged Linux only")
    os.umask(0o077)
    out = args.out.resolve()
    out.mkdir(parents=True)
    prepare(args.oracle, out, live=True)
    results = {}
    with tempfile.TemporaryDirectory(prefix="info-drain-") as tmp:
        scratch = Path(tmp)
        src, dep = copy_sources(scratch)
        instrument(src, dep, out)
        trace = build(src, dep, out, scratch / "target", False)
        for name, binary in (("go", out / "go-server"), ("release", args.rust.resolve(strict=True)),
                             ("trace", trace)):
            print("START", name, flush=True)
            exercise(out / name, binary, out / "client")
            results[name] = dict(binary=digest(binary), **inspect(out / name, name == "trace", name == "go"))
            write(out / "summary.json", results)
            print(name, results[name], flush=True)
    if not any(w["shared_lower_bound"] and w["extra_releases"] == 0 and w["max_pending_info"] > 1
               for w in results["trace"]["waves"]):
        raise RuntimeError("no provable shared release observed, keep the result inconclusive")


if __name__ == "__main__":
    main()
