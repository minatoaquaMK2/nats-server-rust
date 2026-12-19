#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Project the real switch experiment onto the post-commit branch of Authority."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

import graph
from oracle import require
from switch_score import only, score, where

PREFIX = ["Split", "Elect", "Write", "Admit"]


def model(folder):
    clean = folder / "Authority/clean"
    counter = folder / "Authority/stale-flag"
    require("Invariant PriorWrites is violated" in (counter / "tlc.log").read_text(),
            "missing local-flag control")
    control = json.loads((counter / "replay.json").read_text())
    steps = [r["action"] for r in control[1:]]
    require(steps == PREFIX + ["Authorize", "Capture", "Finish"], "unexpected control history")
    end = control[-1]["state"]
    require(end["stage"] == "Returned" and end["need"] == "2" and end["image"] == "Exact"
            and end["vote"] == "None" and end["link"] == "Cut", "unexpected stale image")
    # Follow the *same* prefix on the complete clean TLC graph. No arbitrary
    # search depth. Explore the entire reachable closure up to the heal.
    states, successors = {}, defaultdict(set)
    for line in (clean / "graph.dot").read_text().splitlines():
        if match := graph.NODE.match(line):
            states[match[1]] = graph.fields(match[2])
        elif match := graph.LINK.match(line):
            successors[match[1]].add((match[3], match[2]))
    require((len(states), sum(map(len, successors.values()))) == graph.SIZE["Authority"],
            "incomplete TLC graph")
    initial, = [k for k, v in states.items() if v == control[0]["state"]]
    node = initial
    for i, action in enumerate(PREFIX, 1):
        node, = [target for label, target in successors[node] if label == action]
        require(states[node] == control[i]["state"], "mismatched prefix")
    work, seen = [node], set()
    while work:
        current = work.pop()
        if current in seen:
            continue
        seen.add(current)
        require(states[current]["link"] == "Cut" and states[current]["need"] == "2", "invalid cut")
        for action, dst in successors[current]:
            if action != "Heal":
                work.append(dst)
    outcomes = Counter(states[n]["stage"] for n in seen)
    require(set(outcomes) == {"Waiting", "Rejected"}, "return reachable without healing")
    return dict(prefix=PREFIX, forbidden_control=steps, clean_before_healing=dict(outcomes))


def classify(e, old, ack, heal):
    require(ack < e["start"] < e["ns"] < heal and e["node"] == old, "not a post-commit isolated read")
    if e["status"] == "api" and (e["error"], e["code"]) == (503, 10008):
        return "rejected"
    if e["status"] != "ok":
        return "other failure"
    # The stream last sequence advanced from 5 to 6. The consumer ACK floor
    # advanced from 0 to 1. Never use a leader label as proof of the state.
    require(e["method"] in ("stream", "consumer"), "unknown method")
    if e["method"] == "stream":
        stale = e["position"][2] == 5
    else:
        stale = e["position"][2:4] == [0, 0]
    require(stale, "isolated read claims new state")
    require(e["leader"] in ("", old), "unknown successor label")
    return "prior image with old label" if e["leader"] else "prior image without leader"


def history(formal, receipts):
    result = model(formal)
    calls = []
    summary = Counter()
    count = int((receipts / "runs").read_text())
    require(1 <= count <= 10 and (receipts / "exit").read_text().strip() == "0", "incomplete run")
    for run in range(1, count + 1):
        for kind in ("candidate", "go"):
            for method in ("stream", "consumer"):
                tag = f"{run}-{kind}-{method}"
                p = receipts / tag
                require((receipts / (tag + ".rc")).read_text().strip() == "0"
                        and not (p / "failure.log").exists(), "failed switch run")
                case = score(p)
                require(case["target"] == method and case["program"] == kind, "wrong experiment")
                steps = list(map(json.loads, (p / "steps.jsonl").read_text().splitlines()))
                old = case["old"]
                _, cut, heal = where(steps, step="switch")
                elected = only(steps, step="observe", stage="elected", method=method)
                write = only(steps, step="published", seq=6)
                done = only(steps, step="committed", ack=1)
                require(cut["ns"] < elected["start"] < elected["ns"] < write["ns"] < done["ns"]
                        and elected["leader"] != old, "missing election before progress")
                # Restrict to the API whose actual leader was disconnected.
                # Keep label-less projections separate from the flag example.
                for stage in ("after-commit", "later", "stable"):
                    e = only(steps, step="observe", method=method, node=old, stage=stage)
                    outcome = classify(e, old, done["ns"], heal["ns"])
                    if kind == "candidate":
                        require(outcome == "rejected", "unexpected Rust result")
                    summary[f"{kind} {method} {outcome}"] += 1
                    calls.append(dict(experiment=tag, stage=stage, outcome=outcome, node=old,
                                      position=e.get("position"), label=e.get("leader"),
                                      cut_ns=cut["ns"], elected_ns=elected["ns"], commit_ns=done["ns"],
                                      start_ns=e["start"], end_ns=e["ns"], heal_ns=heal["ns"]))
    observed = {m: summary[f"go {m} prior image with old label"] for m in ("stream", "consumer")}
    return dict(**result, selected=sorted(summary.items()), witnesses=observed, calls=calls)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("formal", type=Path)
    parser.add_argument("lan", type=Path)
    args = parser.parse_args()
    result = history(args.formal, args.lan)
    print(json.dumps(result, indent=2, sort_keys=True))
    require(all(result["witnesses"].values()), "inconclusive for an API, keep the original observations")
