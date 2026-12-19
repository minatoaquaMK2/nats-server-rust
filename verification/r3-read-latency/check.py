#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise fresh ReadIndex, capture, follower evidence and reply checks using compiled Rust."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from check_graph import check_graph

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DECISION = "experiments/openraft/src/r3/metadata/decision.rs"
JAR = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"

# Each edit is made on actual product bytes in a throwaway directory. The
# Rust driver, independent TLA+ invariants and traces are identical in all runs.
CONTROLS = {
    "no-quorum": ("read.filter(", "read.or(Some(Position { term: self.term, index: 0 })).filter(", "FreshMajority"),
    "wrong-term": (" && log.term == self.term", "", "SameLeadership"),
    "changed-leader": ("self.current(seen) && ", "", "SameLeadership"),
    "lag": ("applied.index >= self.index", "true", "CurrentImage"),
    "image-term": ("applied.term == self.term && ", "", "CurrentImage"),
    "roster": ("same_members && ", "", "SameVoters"),
    "outstanding": ("sent > start", "sent >= start", "NewRequest"),
    "other-session": (" && same_route &&", " &&", "SameSession"),
    "stale-peer": ("same_route && self.reached(applied)", "same_route", "CoversReply"),
    "late-change": ("self.current(seen).then_some(reply)", "Some(reply)", "FinalCheck"),
}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def write(path, value):
    path.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n")


def rows(exe):
    table = {}
    for line in subprocess.check_output([exe], text=True, timeout=10).splitlines():
        group, key, answer = line.split()
        cases = table.setdefault(group, {})
        require(key not in cases and answer in ("true", "false"), "duplicate or invalid probe result")
        cases[key] = answer == "true"
    return table


def replay(exe, out, log):
    # Re-run the product predicate reached by each counterexample step.
    mapping = {"Barrier": ("Grant", "grant"), "Capture": ("Capture", "image"),
               "Finish": ("Current", "source"), "Receive": ("Current", "origin")}
    records = []
    for block in re.split(r"^State \d+: <", log, flags=re.M)[1:]:
        action = block.split()[0]
        v = dict(re.findall(r'^/\\ (\w+) = "?(\w+)', block, re.M))
        step = dict(action=action, state=v)
        if action in mapping or (action == "Check" and v["evidence"] != "Absent"):
            if action == "Check":
                group = "Advanced" if v["image"] == "Advanced" else "Exact"
                case = v["evidence"]
            else:
                group, field = mapping[action]
                case = v[field]
            actual = rows(exe)[group][case]
            want = v["phase"] != ("Ask" if action == "Check" else "Refused")
            require(actual == want, f"unreproducible TLC step {action}")
            step.update(group=group, case=case, actual=actual)
        else:
            require(action in {"Initial", "Advance", "Applied", "Check"}, f"unmapped step {action}")
        records.append(step)
    require(len(records) >= 2 and "actual" in records[-1], "missing decision at counterexample")
    write(out / "replay.json", records)
    return [r["action"] for r in records[1:]]


def coverage(table, graph):
    expected = {"Current": (4, {"Stable"}), "Grant": (6, {"Fresh"}),
                "Capture": (5, {"Exact", "Advanced"}), "Exact": (8, {"Fresh", "Ahead", "Floor"}),
                "Advanced": (8, {"Fresh", "Ahead"})}
    require(set(table) == set(expected), "compiled decision groups")
    for group, (count, yes) in expected.items():
        cases = table[group]
        require(len(cases) == count and {k for k, v in cases.items() if v} == yes, group)
    return check_graph(graph.read_text())


def run(folder, label, jar):
    out = folder / label
    out.mkdir()
    for name in ("Metadata.tla", "Metadata.cfg", "view.mjs"):
        shutil.copyfile(HERE / name, out / name)
    code = (ROOT / DECISION).read_text()
    if label in CONTROLS:
        old, new, _ = CONTROLS[label]
        require(code.count(old) == 1, f"review mutation {label}")
        code = code.replace(old, new)
    with tempfile.TemporaryDirectory(prefix="r3-metadata-") as tmp:
        tmp = Path(tmp)
        (tmp / "decision.rs").write_text(code)
        (out / "decision.sha256").write_text(sha256(code.encode()).hexdigest() + "\n")
        shutil.copyfile(HERE / "probe.rs", tmp / "probe.rs")
        with (out / "build.log").open("w") as log:
            subprocess.run(["rustc", "--edition=2021", "probe.rs", "-o", "probe"], cwd=tmp,
                           stdout=log, stderr=subprocess.STDOUT, check=True, timeout=90)
        exe = tmp / "probe"
        table = rows(exe)
        write(out / "rows.json", table)
        data = ["------------------- MODULE RustRows -------------------"]
        for group, cases in table.items():
            items = [f"{key} |-> {str(value).upper()}" for key, value in cases.items()]
            data.append(f"Rust{group} == [" + ",\n  ".join(items) + "]")
        (out / "RustRows.tla").write_text("\n".join(data + ["====================================================", ""]))
        cmd = [os.environ.get("JAVA", "java"), "-XX:+UseParallelGC", "-cp", str(jar), "tlc2.TLC",
               "-workers", "1", "-fp", "0", "-seed", "1", "-config", "Metadata.cfg",
               "-metadir", "meta", "-dump", "dot,actionlabels", "graph", "Metadata"]
        write(out / "command.json", cmd)
        with (out / "tlc.log").open("w") as log:
            proc = subprocess.run(cmd, cwd=out, stdout=log, stderr=subprocess.STDOUT, timeout=120)
        log = (out / "tlc.log").read_text()
        violations = re.findall(r"Invariant (\w+) is violated", log)
        if violations:
            steps = replay(exe, out, log)
            require(proc.returncode == 12 and label in CONTROLS and violations == [CONTROLS[label][2]],
                    f"{label}: {violations}, see {out / 'tlc.log'}")
            print(f"DETECTED {label} {violations[0]} via {' '.join(steps)}, Rust replay agrees")
            return dict(rule=violations[0], steps=steps)
        counts = re.search(r"(\d+) states generated, (\d+) distinct states found, 0 states left on queue", log)
        require(label not in CONTROLS and proc.returncode == 0 and counts and
                "Model checking completed. No error has been found." in log, f"see {out / 'tlc.log'}")
        states, actions = coverage(table, out / "graph.dot")
        edges = sum(actions.values())
        require((states, edges) == (486, 841) and states == int(counts[2])
                and edges + 2 == int(counts[1]), "incomplete state space")
        write(out / "transitions.json", actions)
        print(f"PASS {label} {counts[2]} states, {edges} distinct transitions")
        return dict(states=int(counts[2]), edges=edges, table=table)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    base = args.out.resolve()
    require(not base.is_relative_to(ROOT), "select a new external directory")
    jar = Path(os.environ["TLA2TOOLS"]).resolve(strict=True)
    require(sha256(jar.read_bytes()).hexdigest() == JAR, "TLA+ tools v1.7.4 required")
    def fingerprints():
        return {str(f.relative_to(ROOT)): sha256(f.read_bytes()).hexdigest()
                for f in [ROOT / DECISION, *(HERE / name for name in
                        ("probe.rs", "Metadata.tla", "Metadata.cfg", "check.py", "check_graph.py", "view.mjs"))]}
    before = fingerprints()
    base.mkdir(parents=True)
    write(base / "inputs.json", dict(files=before, jar=JAR, rustc=subprocess.check_output(["rustc", "-Vv"], text=True)))
    labels = ["clean"] if args.quick else ["clean", *CONTROLS, "restored"]
    results = {label: run(base, label, jar) for label in labels}
    require(args.quick or results["clean"] == results["restored"], "different restoration")
    require(fingerprints() == before, "changed inputs")
    if not args.quick:
        for name in ("graph.dot", "decision.sha256", "rows.json", "RustRows.tla"):
            require((base / "clean" / name).read_bytes() == (base / "restored" / name).read_bytes(),
                    f"changed {name} after restore")
    write(base / "summary.json", results)


if __name__ == "__main__":
    main()
