#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""TLC, compiled guards, counterexample replay and restored graph equality."""
import argparse
import importlib.util
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import dependency
import graph
import ingress
from oracle import HERE, digest, require, write

META = HERE.parent / "r3-read-latency"
sys.path.insert(0, str(META))
spec = importlib.util.spec_from_file_location("metadata_check", META / "check.py")
meta = importlib.util.module_from_spec(spec)
spec.loader.exec_module(meta)

# Each negative run isolates its named claim. Clean and restored runs keep
# the entire config intact. An "overclaim" uses an unmodified model and code.
CONTROLS = {
    "Window": {
        "ten-seconds": ("Strict", "HardTen"),
        "twenty-seconds": ("Strict", "HardTwenty"),
        "leader-only": ("Strict", "StreamOnlyLeader"),
    },
    "Authority": {
        "no-quorum": ("Strict", "FreshEvidence"),
        "lag": ("Strict", "Covered"),
        "roster": ("Strict", "Covered"),
        "late-change": ("Strict", "KnownEpoch"),
        "local-flag": ("Flag", "NoMinority"),
        "stale-flag": ("Flag", "PriorWrites"),
        "paused-cache": ("FrozenCache", "PriorWrites"),
        "instant-cutoff": ("Strict", "OnlineAtReturn"),
    },
    "Voters": {
        "arrival-stamp": ("Arrival", "Grounded"),
        "late-minority": ("Arrival", "NoSolo"),
        "late-term": ("Arrival", "NoOldRead"),
    },
    "Reuse": {
        "equal": ("Strict", "FreshFirst"),
        "single-flight": ("SingleFlight", "FreshSecond"),
        "serial-cache": ("FirstResult", "NoCarry"),
        "shared-floor": ("ShareFloor", "OwnFloor"),
    },
}


def module(out, name, header, rows):
    text = [f"---------------- MODULE {name} ----------------"]
    for group, table in rows.items():
        members = [f"{k} |-> {str(v).upper()}" for k, v in table.items()]
        text.append(f"{header}{group} == [" + ",\n  ".join(members) + "]")
    (out / (name + ".tla")).write_text("\n".join(text + ["===================================", ""]))


def compiled(base, out, name, label):
    rows = {}
    if name == "Authority":
        code = (meta.ROOT / meta.DECISION).read_text()
        if label in meta.CONTROLS:
            old, new, _ = meta.CONTROLS[label]
            require(code.count(old) == 1, "review metadata control")
            code = code.replace(old, new)
        with tempfile.TemporaryDirectory(prefix="read-decision-") as tmp:
            root = Path(tmp)
            file = root / "decision.rs"
            file.write_text(code)
            (out / "decision.sha256").write_text(digest(file) + "\n")
            shutil.copyfile(META / "probe.rs", root / "probe.rs")
            with (out / "compile.log").open("xb") as log:
                subprocess.run(["rustc", "--edition=2021", "probe.rs", "-o", "probe"], cwd=root,
                               stdout=log, stderr=subprocess.STDOUT, timeout=90, check=True)
            rows = meta.rows(root / "probe")
        module(out, "RustRows", "Rust", rows)
    elif name in ("Reuse", "Voters"):
        tag = label if label in ("equal", "restored") else "clean"
        for line in (base / "queue" / tag / "rows").read_text().splitlines():
            group, key, result = line.split()
            if group.startswith("Voter") != (name == "Voters"):
                continue
            cases = rows.setdefault(group, {})
            require(key not in cases and result in ("true", "false"), "invalid queue result")
            cases[key] = result == "true"
        if name == "Reuse":
            require(set(rows) == {"First", "Same", "Tick"}
                    and all(set(row) == set(graph.STAMPS) for row in rows.values()), "incomplete queue")
            module(out, "QueueRows", "Queue", rows)
        else:
            require(set(rows) == {"VoterFirst", "VoterSecond"}, "missing voter combinations")
            items = ["------------- MODULE VoterRows -------------"]
            for group, table in rows.items():
                require(len(table) == 9, "incomplete voter rows")
                matrix = ["<<" + ", ".join(str(table[f"B{b}C{c}"]).upper()
                          for c in range(3)) + ">>" for b in range(3)]
                items.append(group + " == <<" + ", ".join(matrix) + ">>")
            (out / "VoterRows.tla").write_text("\n".join(items + ["========================", ""]))
    write(out / "rows.json", rows)
    return rows


def run(base, jar, name, label):
    out = base / name / label
    out.mkdir(parents=True)
    shutil.copyfile(HERE / f"{name}.tla", out / f"{name}.tla")
    shutil.copyfile(HERE / f"{name}.mjs", out / "view.mjs")
    cfg = (HERE / f"{name}.cfg").read_text()
    rows = compiled(base, out, name, label)
    mode, expected = CONTROLS[name].get(label, ("Strict", None))
    if expected:
        cfg = cfg.split("INVARIANT")[0].replace('"Strict"', f'"{mode}"')
        cfg += f"INVARIANT Types {expected}\n"
    (out / f"{name}.cfg").write_text(cfg)
    args = [os.environ.get("JAVA", "java"), "-XX:+UseParallelGC", "-Xmx1024m",
            "-cp", str(jar), "tlc2.TLC", "-workers", "1", "-fp", "0", "-seed", "1",
            "-config", f"{name}.cfg", "-metadir", "meta", "-dump", "dot,actionlabels", "graph", name]
    write(out / "command.json", args)
    file = out / "tlc.log"
    with file.open("xb") as log:
        result = subprocess.run(args, cwd=out, stdout=log, stderr=subprocess.STDOUT, timeout=180)
    body = file.read_text()
    violated = re.findall(r"Invariant (\w+) is violated", body)
    if expected:
        require(result.returncode == 12 and violated == [expected], f"missed {name} {label}, see {file}")
        steps = graph.trace(name, out, body, rows, mode)
        print("DETECTED", name, label, expected, "via", *steps, flush=True)
        return dict(claim=expected, steps=steps, mode=mode)
    counts = re.search(r"(\d+) states generated, (\d+) distinct states found, 0 states left on queue", body)
    require(result.returncode == 0 and not violated and counts and
            "Model checking completed. No error has been found." in body, f"incomplete check {file}")
    summary = graph.check(name, out, int(counts[1]), int(counts[2]), rows)
    write(out / "summary.json", summary)
    print("PASS", name, label, summary["states"], "states", summary["transitions"], "edges", flush=True)
    return summary


def models(out, jar, quick):
    scores = {}
    for name, controls in CONTROLS.items():
        values = scores[name] = {}
        values["clean"] = run(out, jar, name, "clean")
        if not quick:
            for label in controls:
                values[label] = run(out, jar, name, label)
            values["restored"] = run(out, jar, name, "restored")
            require(values["restored"] == values["clean"], f"graph not restored for {name}")
    write(out / "scores.json", scores)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("--quick", action="store_true", help="clean only, no controls or restoration")
    args = ap.parse_args()
    os.umask(0o077)
    out = args.out.resolve()
    require(not out.is_relative_to(dependency.ROOT), "choose a new external output directory")
    jar = Path(os.environ["TLA2TOOLS"]).resolve(strict=True)
    require(digest(jar) == meta.JAR, "expected TLA+ tools 1.7.4")
    out.mkdir(parents=True)
    write(out / "environment.json", dict(tla=digest(jar), rustc=subprocess.check_output(
        ["rustc", "-Vv"], text=True), cargo=subprocess.check_output(["cargo", "-V"], text=True)))
    for part in ("queue", "ingress"):
        (out / part).mkdir()
    dependency.probe(out / "queue", ["clean"] if args.quick else ["clean", "equal", "restored"])
    models(out, jar, args.quick)
    ingress.check(out / "ingress", args.quick)


if __name__ == "__main__":
    main()
