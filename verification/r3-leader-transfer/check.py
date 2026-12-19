#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the bounded SIGTERM model with compiled Rust decisions and isolated negative controls."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DECISION = "experiments/openraft/src/r3/handoff/decision.rs"
CLI = "src/lib.rs"
JAR = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"

# Change a single product expression in a fresh temporary copy. Leave the
# model, oracle, probe and checkout byte-for-byte identical across cases.
CONTROLS = {
    "missing-peer": (DECISION, " || !applied[1]", "", "BothApplied"),
    "old-term": (DECISION, "view.term > self.old.term", "view.term >= self.old.term", "NewTerm"),
    "old-majority": (DECISION, "read_index && other_applied &&", "read_index &&", "SurvivorQuorum"),
    "lost-view": (DECISION, " && v.term == elected.term", "", "StillCurrent"),
    "early-resume": (DECISION, "v.term > old_term", "v.term >= old_term", "WaitBeforeSubmit"),
    "over-budget": (CLI, "TRANSFER_TIMEOUT: Duration = Duration::from_secs(3)",
                    "TRANSFER_TIMEOUT: Duration = Duration::from_secs(4)", "TransferBound"),
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def write(file, data):
    file.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def hashes():
    return {p: sha256((ROOT / p).read_bytes()).hexdigest() for _, p in manifest()}


def manifest():
    return [line.split() for line in (HERE / "sync.sha256").read_text().splitlines()]


def compile_probe(tmp, out, label):
    src = {name: (ROOT / name).read_text() for name in (CLI, DECISION)}
    if label in CONTROLS:
        path, old, new, _ = CONTROLS[label]
        require(src[path].count(old) == 1, f"review scratch edit {label}")
        src[path] = src[path].replace(old, new)
    cli = src[CLI]
    require(cli.count("before_stop(active.transfer, terminate, TRANSFER_TIMEOUT)") == 1
            and cli.count("timeout(REPLICA_STOP_TIMEOUT, async {") == 1
            and "timeout(budget, task)" in cli, "review CLI timeout mapping")
    limits = re.findall(r"^const (?:TRANSFER_TIMEOUT|REPLICA_STOP_TIMEOUT): Duration = .*?;$", cli, re.M)
    require(len(limits) == 2, "missing CLI deadlines")
    (tmp / "decision.rs").write_text(src[DECISION])
    (tmp / "timeouts.rs").write_text("\n".join(limits) + "\n")
    shutil.copyfile(HERE / "probe.rs", tmp / "probe.rs")
    write(out / "sources.json", {k: sha256(v.encode()).hexdigest() for k, v in src.items()})
    with (out / "build.log").open("w") as log:
        subprocess.run(["rustc", "--edition=2021", "probe.rs", "-o", "probe"], cwd=tmp,
                       stdout=log, stderr=subprocess.STDOUT, check=True, timeout=90)
    return tmp / "probe"


def rows(binary):
    table = {}
    for line in subprocess.check_output([binary], text=True, timeout=10).splitlines():
        name, case, value = line.split()
        group = table.setdefault(name, {})
        require(case not in group, "duplicate Rust observation")
        group[case] = json.loads(value)
    return table


def module(table):
    data = ["------------------ MODULE RustRows ------------------"]
    for name, cases in table.items():
        items = [f"{k} |-> {str(v).upper()}" for k, v in cases.items()]
        data.append(f"Rust{name} == [" + ",\n    ".join(items) + "]")
    return "\n".join(data + ["====================================================", ""])


def coverage(table, graph):
    # Reject vacuous clean runs, including an implementation that refuses
    # every transfer or an edit that removes the negative examples.
    expected = {"Select": (11, {"Both"}), "Election": (6, {"Elected"}),
                "Survivors": (8, {"Proof7"}), "Confirm": (12, {"YesCurrent", "YesFurther"}),
                "Resume": (5, {"Fresh", "Later"})}
    for group, (count, passing) in expected.items():
        actual = table[group]
        require(len(actual) == count and {k for k, v in actual.items() if v} == passing,
                f"review compiled {group} results")
    require(table["Limits"] == {"Transfer": 3, "Stop": 8}, "unexpected source deadlines")
    text = graph.read_text().replace('\\"', '"')
    edges = set(re.findall(r'(-?\d+) -> (-?\d+) \[label="(\w+)"', text))
    labels = {label for _, _, label in edges}
    wanted = {"InFlight", "FinishOld", "Prepared", "During", "Select", "Observe", "Barrier",
              "Confirm", "Resume", "Submit", "Abort", "Tick", "Done"}
    require(labels == wanted, f"unexpected reachable actions {labels ^ wanted}")
    active = {a for a, _, label in edges if label != "Done"}
    require(len(edges) == 679 and len(active) == 117, "review the bounded transition graph")
    for action in ("Abort", "Tick"):
        require({a for a, _, label in edges if label == action} == active,
                f"missing {action} in an active phase")
    for k, values in {"phase": ["Complete", "Incomplete"], "client": ["Submitted", "Declined"]}.items():
        for v in values:
            require(f'{k} = "{v}"' in text, f"unreachable {k}={v}")


def replay(log, binary, out):
    # TLC's shortest traces are replayed on the same compiled decisions.
    # Draining, scheduling and clocks are model events, not network RPCs.
    actions = {"Select": ("Select", "evidence"), "Observe": ("Election", "evidence"),
               "Barrier": ("Survivors", "evidence"), "Confirm": ("Confirm", "evidence"),
               "Resume": ("Resume", "resumed")}
    records = []
    for block in re.split(r"^State \d+: <", log, flags=re.M)[1:]:
        action = block.split()[0]
        values = dict(re.findall(r'^/\\ (\w+) = "?(\w+)', block, re.M))
        record = dict(action=action, state=values)
        if action in actions:
            group, field = actions[action]
            case = values[field]
            result = rows(binary)[group][case]
            require(result, f"Rust rejected a step TLC accepted at {action}")
            record.update(rust_group=group, case=case, observed=result)
        elif action == "Tick":
            seconds = rows(binary)["Limits"]["Transfer"]
            require(int(values["elapsed"]) < seconds, "Rust timeout disagrees")
            record.update(rust_timeout=seconds)
        else:
            require(action in {"Initial", "Prepared", "During"}, f"unmapped counterexample step {action}")
        records.append(record)
    write(out / "replay.json", records)
    require(len(records) >= 2, "missing counterexample")
    return [r["action"] for r in records[1:]]


def run_case(base, label, jar):
    out = base / label
    out.mkdir()
    for name in ("Handoff.tla", "Handoff.cfg", "view.mjs"):
        shutil.copyfile(HERE / name, out / name)
    with tempfile.TemporaryDirectory(prefix="leader-decision-") as scratch:
        binary = compile_probe(Path(scratch), out, label)
        table = rows(binary)
        write(out / "rows.json", table)
        (out / "RustRows.tla").write_text(module(table))
        cmd = [os.environ.get("JAVA", "java"), "-XX:+UseParallelGC", "-cp", str(jar), "tlc2.TLC",
               "-workers", "1", "-fp", "0", "-seed", "1", "-config", "Handoff.cfg", "-metadir",
               "meta", "-dump", "dot,actionlabels", "graph", "Handoff"]
        write(out / "command.json", cmd)
        with (out / "tlc.log").open("w") as f:
            proc = subprocess.run(cmd, cwd=out, stdout=f, stderr=subprocess.STDOUT, timeout=120)
        log = (out / "tlc.log").read_text()
        violations = re.findall(r"Invariant (\w+) is violated", log)
        if violations:
            steps = replay(log, binary, out)
            require(proc.returncode == 12 and label in CONTROLS and violations == [CONTROLS[label][3]],
                    f"{label} {violations}, see {out / 'tlc.log'}")
            print(f"DETECTED {label} {violations[0]} via {' '.join(steps)}, Rust replay agrees")
            return dict(rule=violations[0], steps=steps)
        counts = re.search(r"(\d+) states generated, (\d+) distinct states found, 0 states left on queue", log)
        require(label not in CONTROLS and proc.returncode == 0 and counts and
                "Model checking completed. No error has been found." in log,
                f"incomplete TLC check or missed control, see {out / 'tlc.log'}")
        coverage(table, out / "graph.dot")
        require(int(counts[2]) == 211, "review distinct state count")
        print(f"PASS {label} {counts[2]} states, 679 distinct transitions, 13 actions")
        return dict(states=int(counts[2]), generated=int(counts[1]), table=table)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--quick", action="store_true", help="skip the scratch controls and restored pass")
    args = ap.parse_args()
    base = args.out.resolve()
    require(not base.is_relative_to(ROOT), "use a new external output directory")
    jar = Path(os.environ["TLA2TOOLS"]).resolve(strict=True)
    require(sha256(jar.read_bytes()).hexdigest() == JAR, "use TLA+ tools v1.7.4")
    before = hashes()
    changed = [p for h, p in manifest() if h != before[p]]
    if changed:
        print("REVIEW the model mapping for", ", ".join(changed))
    base.mkdir(parents=True)
    write(base / "inputs.json", dict(sources=before, review=changed, jar=JAR,
          rustc=subprocess.check_output(["rustc", "-Vv"], text=True)))
    result = {}
    for label in (["clean"] if args.quick else ["clean", *CONTROLS, "restored"]):
        result[label] = run_case(base, label, jar)
    require(args.quick or result["clean"] == result["restored"], "results changed on restore")
    require(before == hashes(), "product changed during verification")
    write(base / "summary.json", result)


if __name__ == "__main__":
    main()
