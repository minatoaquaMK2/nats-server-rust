#!/usr/bin/env python3
"""Validate the report and per-server operation logs produced by replay.py."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path

from fetch_oracle import ORACLE_SHA, HERE
from parity import digest, harness_digest
from wire import check, same


def verify(report_path, folder):
    report = json.loads(report_path.read_text())
    same(report["mode"], "differential", "reference-only is not a replay comparison")
    same(report["oracle_sha256"], ORACLE_SHA)
    same(report["model_sha256"], digest(HERE / "replay.py"), "model revision")
    same(report["harness_sha256"], harness_digest(), "harness revision")
    check(report["rust_sha256"] and report["rust_sha256"] != ORACLE_SHA, "candidate digest")
    models = {k.split(".")[0] for k in report["cases"]}
    check(models and models <= {"core", "stream", "explicit", "cumulative"}, "model names")
    expected = {f"{m}.seed_{seed}" for m in models for seed in report["seeds"]}
    same(set(report["cases"]), expected, "incomplete model/seed matrix")
    same(report["counts"], {"MATCH": len(expected)}, "not an all-matched campaign")
    output = {"rust_sha256": report["rust_sha256"], "matched_traces": len(expected),
              "modeled_steps": len(expected) * report["steps_per_seed"], "models": {}}
    for model in sorted(models):
        totals = Counter()
        for seed in report["seeds"]:
            name = f"{model}.seed_{seed}"
            item = report["cases"][name]
            same(item["verdict"], "MATCH", name)
            observations = item["reference"]["observed"]
            same(item["candidate"]["observed"], observations, name)
            same(observations["seed"], seed)
            same(observations["steps"], report["steps_per_seed"])
            logs = []
            for side in ("reference", "candidate"):
                data = (folder / f"{model}-{seed}-{side}.jsonl").read_bytes()
                same(hashlib.sha256(data).hexdigest(), observations["trace_sha256"], name + " " + side)
                lines = [json.loads(line) for line in data.splitlines()]
                check(lines and len(lines) >= observations["steps"], name + " truncated operation stream")
                logs.append(data)
            same(logs[0], logs[1], "different operation inputs for " + name)
            totals.update(observations["counts"])
        output["models"][model] = dict(sorted(totals.items()))
    return output


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("report", type=Path)
    p.add_argument("traces", type=Path)
    args = p.parse_args()
    print(json.dumps(verify(args.report, args.traces), indent=2))
