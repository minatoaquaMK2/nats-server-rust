#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare two ordinary Rust releases using the original single-connection SDK lab."""

import argparse
import os
import sys
import tempfile
from pathlib import Path
from statistics import median

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "go-r3-failover"))
from collect import build, check_source, fingerprints, prepare
from lab import HERE, run_group
from receipts import inspect

from timings import audit, check, observation, write


def schedule(blocks):
    """Balance build order separately for each choice of surviving follower."""
    check(blocks > 0, "positive number of blocks required")
    for n in range(4 * blocks):
        order = ("base", "candidate") if n % 4 in (0, 3) else ("candidate", "base")
        yield n + 1, n % 2, order


def paired(rows, blocks):
    result = {"direct": [], "forwarded": []}
    check(len(rows) == blocks * 8, "incomplete crossover")
    entries = iter(rows)
    for pair, pick, order in schedule(blocks):
        sample, roles = {}, []
        for name in order:
            item = next(entries)
            check((item["pair"], item["pick"], item["name"]) == (pair, pick, name), "unexpected order")
            timing = item["timing"]
            roles.append(timing["retained"] == timing["leader"])
            sample[name] = timing["release_to_sdk_ns"]
            check(sample[name] > 0, "empty interval")
        check(roles[0] == roles[1], f"pair {pair} changed between direct and forwarded")
        path = "direct" if roles[0] else "forwarded"
        result[path].append(
            dict(pair=pair, first=order[0], **sample, delta=sample["candidate"] - sample["base"])
        )
    for role, samples in result.items():
        for name in ("base", "candidate"):
            check(sum(s["first"] == name for s in samples) == blocks, f"{role} order imbalance")
    return result


def summarize(samples):
    return dict(
        n=len(samples),
        faster=sum(s["delta"] < 0 for s in samples),
        **{key + "_median_ns": median(s[key] for s in samples) for key in ("base", "candidate", "delta")},
    )


def run(oracle, base, candidate, out, blocks):
    check(
        sys.platform == "linux" and os.getuid() > 0 and Path("/proc/self/net/tcp").is_file(),
        "use a disposable non-root Linux account with procfs",
    )
    for tree in (oracle, HERE.parents[1]):
        check(not out.is_relative_to(tree), "use an external output")
    plan = list(schedule(blocks))
    os.umask(0o077)
    out.mkdir(parents=True)
    write(out / "schedule.json", plan)
    logs = out / "preflight"
    logs.mkdir()
    check_source(oracle)
    env = prepare(oracle, logs, False)
    samples = []
    with tempfile.TemporaryDirectory(prefix="r3-crossover-") as tmp:
        bins = build(oracle, base, Path(tmp), logs, env)
        bins["base"] = bins.pop("rust")
        bins["candidate"] = candidate
        ids = fingerprints(bins)
        check(ids["base"]["sha256"] != ids["candidate"]["sha256"], "need two distinct binaries")
        write(out / "binaries.json", ids)
        for pair, pick, order in plan:
            for name in order:
                paths = dict(server=str(bins[name]), client=str(bins["client"]), uid=os.getuid())
                path = out / f"{pair}-{name}"
                print(path.name, "starting", flush=True)
                observed = run_group(path, bins[name], bins["client"], pick)
                info = inspect(path, "rust", pick, paths)
                check(observed == info["summary"], "collection disagrees with receipts")
                evidence = audit(path, info)
                timing = observation(path, info, True, "release")
                samples.append(dict(pair=pair, pick=pick, name=name, timing=timing, transfer=evidence))
                write(out / "samples.json", samples)
                print(
                    path.name, timing["retained"], "->", timing["leader"], timing["release_to_sdk_ns"], "ns"
                )
        check(fingerprints(bins) == ids, "binary changed")
    check_source(oracle)
    both = paired(samples, blocks)
    write(out / "pairs.json", both)
    groups = dict(both, all=both["direct"] + both["forwarded"])
    totals = {k: summarize(v) for k, v in groups.items()}
    write(out / "summary.json", totals)
    for role, metrics in totals.items():
        print(role, metrics)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("oracle", type=Path)
    p.add_argument("base", type=Path)
    p.add_argument("candidate", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--blocks", type=int, default=3)
    a = p.parse_args()
    run(
        a.oracle.resolve(strict=True),
        a.base.resolve(strict=True),
        a.candidate.resolve(strict=True),
        a.output.resolve(),
        a.blocks,
    )
