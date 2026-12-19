#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate TLA+ observations from the actual Rust replica and check cold resume."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
JS = "crates/nats-rust-jetstream"
CONSUMER = JS + "/src/consumer.rs"
REPLICA = JS + "/src/replica.rs"
TLC = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
COUNT = 5
STEPS = 3 * COUNT
ACTIONS = ("PullWork", "PullAudit", "ApplyWork", "ApplyAudit",
           "ConfirmWork", "ConfirmAudit", "Stop", "Reopen", "Bind", "Done")
# Each edit is applied to real Rust in a fresh temporary tree. The proof and
# the config stay identical. The third control models loss of per-name progress
# while rebuilding the in-memory consumers from the decoded catalog.
RESTORE_SITE = "        Ok(Self {\n            catalog,\n            clock,\n            state,\n            histories,"
WRONG_RESTORE = """        let mut state = state;
        for stream in state.streams.values_mut() {
            if let Some(template) = stream.consumers.values().next().cloned() {
                for reader in stream.consumers.values_mut() {
                    reader.copy_progress_from(&template);
                }
            }
        }
"""
COPY_PROGRESS = b"""
impl Consumer {
    pub(crate) fn copy_progress_from(&mut self, other: &Consumer) {
        self.cursor = other.cursor;
        self.delivery = other.delivery;
        self.floor = other.floor;
        self.stream_floor = other.stream_floor;
    }
}
"""
CONTROLS = {
    "backlog": (CONSUMER, '"num_pending":self.tally(records)',
                '"num_pending":self.tally(records)+self.pending.len()', "DeliveryOrder", 1),
    "early-floor": (CONSUMER, '"stream_seq":self.stream_floor}',
                    '"stream_seq":self.cursor}', "AckPosition", 1),
    "shared-recovery": (REPLICA, RESTORE_SITE, WRONG_RESTORE + RESTORE_SITE, "ColdResume", 5),
}
BUILD = ["cargo", "build", "--locked", "--offline", "-p", "nats-rust-jetstream",
         "--features", "replica-apply", "--example", "r3_table"]


def check(test, reason):
    if not test:
        raise ValueError(reason)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def save(file, data):
    file.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def source_hashes(root):
    return {line.split()[1]: digest(root / line.split()[1])
            for line in (HERE / "sync.sha256").read_text().splitlines()}


def copy_project(tmp, *, probe=True):
    for f in ("Cargo.lock", "Cargo.toml"):
        shutil.copyfile(ROOT / f, tmp / f)
    for folder in ("src", "crates", "maintenance", "distribution", "experiments"):
        shutil.copytree(ROOT / folder, tmp / folder,
                        ignore=shutil.ignore_patterns("target", ".git", "__pycache__", "local", ".venv*"))
    if probe:
        example = tmp / JS / "examples/r3_table.rs"
        example.parent.mkdir(exist_ok=True)
        check(not example.exists(), "choose a fresh example name")
        shutil.copyfile(HERE / "probe.rs", example)


def rust_table(tmp, target, out, originals, label):
    env = {**os.environ, "CARGO_NET_OFFLINE": "true", "CARGO_TARGET_DIR": str(target),
           "CARGO_TERM_COLOR": "never", "CARGO_INCREMENTAL": "0"}
    env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
    inputs = originals.copy()
    if label in CONTROLS:
        file, before, after, _, _ = CONTROLS[label]
        check(inputs[file].count(before.encode()) == 1, f"review source edit {label}")
        inputs[file] = inputs[file].replace(before.encode(), after.encode())
        if label == "shared-recovery":
            inputs[CONSUMER] += COPY_PROGRESS
    for name, data in inputs.items():
        (tmp / name).write_bytes(data)
    ids = source_hashes(tmp)
    save(out / "sources.json", ids)
    with (out / "build.log").open("wb") as log:
        subprocess.run(BUILD, cwd=tmp, check=True, stdout=log, stderr=subprocess.STDOUT,
                       timeout=600, env=env)
    binary = target / "debug/examples/r3_table"
    with (out / "rows.json").open("wb") as data, (out / "probe.log").open("wb") as err:
        subprocess.run([binary, "tables"], cwd=tmp, check=True, stdout=data, stderr=err, timeout=90)
    table = json.loads((out / "rows.json").read_bytes())
    m, rows = table["messages"], table["states"]
    check(m == COUNT and len(rows) == (2 * m + 1)**2, "missing state rows")
    check(table["edges"] == 2 * 2 * m * (2 * m + 1) and table["joins"] == 4 * m**2,
          "incomplete application graph")
    for i, row in enumerate(rows):
        check(row["key"] == list(divmod(i, 2 * m + 1)), "unexpected row order")
    check(ids == source_hashes(tmp), "source changed in compiler run")
    return table, binary


def tla(value):
    if isinstance(value, list):
        return "<<" + ",".join(map(tla, value)) + ">>"
    if type(value) is bool:
        return "TRUE" if value else "FALSE"
    check(type(value) is int and value >= 0, "non-numeric observation")
    return str(value)


def model(out, table):
    for name in ("Durable.tla", "Durable.cfg", "view.mjs"):
        shutil.copyfile(HERE / name, out / name)
    triples = [tla([v["current"], v["reopened"], v["same"]]) for v in table["states"]]
    (out / "RustRows.tla").write_text(
        "---- MODULE RustRows ----\nCount == " + str(table["messages"]) +
        "\nRows == <<\n" + ",\n".join(triples) + "\n>>\n====\n")


def check_tlc(out, jar, java, label):
    command = [java, "-XX:+UseParallelGC", "-cp", str(jar), "tlc2.TLC", "-workers", "1", "-fp", "0", "-seed", "1",
               "-config", "Durable.cfg", "-metadir", "meta", "-dump", "dot,actionlabels", "graph", "Durable"]
    save(out / "command.json", command)
    with (out / "tlc.log").open("w") as log:
        proc = subprocess.run(command, cwd=out, stdout=log, stderr=subprocess.STDOUT, timeout=120)
    log = (out / "tlc.log").read_text()
    broken = re.findall(r"Invariant (\w+) is violated", log)
    trace = re.findall(r"^State \d+: <(\w+) line ", log, re.M)
    if not broken:
        check(proc.returncode == 0 and "Model checking completed. No error has been found." in log
              and "590 states generated, 328 distinct states found, 0 states left on queue." in log,
              f"incomplete TLC check, see {out / 'tlc.log'}")
        check(label not in CONTROLS, f"{label}: failed to detect a deliberately broken copy")
        return None, []
    check(proc.returncode == 12 and len(broken) == 1 and all(k in ACTIONS for k in trace)
          and len(re.findall(r"^State \d+: ", log, re.M)) == len(trace) + 1,
          f"{label}: unexpected TLC exit or path {broken} {trace}, see {out}")
    return broken[0], trace


def expected_edges():
    for work in range(STEPS + 1):
        for audit in range(STEPS + 1):
            current = (work, audit, "Live")
            for i, suffix in enumerate(("Work", "Audit")):
                if current[i] < STEPS:
                    new = list(current)
                    new[i] += 1
                    action = ("Pull", "Apply", "Confirm")[current[i] % 3] + suffix
                    yield current, action, tuple(new)
            if work % 3 == audit % 3 == 0:
                stopped = (work, audit, "Stopped")
                reopened = (work, audit, "Reopened")
                yield current, "Stop", stopped
                yield stopped, "Reopen", reopened
                yield reopened, "Bind", current
            if work == audit == STEPS:
                yield current, "Done", current


def graph(out):
    """Detect a missing action or a vacuous invariant even if TLC exits zero."""
    nodes, edges = {}, []
    for line in (out / "graph.dot").read_text().splitlines():
        if m := re.match(r'(-?\d+) -> (-?\d+) \[label="(\w+)"', line):
            edges.append(m.groups())
        elif m := re.match(r'(-?\d+) \[label=', line):
            fields = dict(re.findall(r'(work|audit|phase) = "?(\w+)', line.replace('\\"', '"')))
            nodes[m[1]] = (int(fields["work"]), int(fields["audit"]), fields["phase"])
    observed = {(nodes[a], label, nodes[b]) for a, b, label in edges}
    wanted = set(expected_edges())
    check(len(nodes) == len(set(nodes.values())) == 328 and len(observed) == len(edges) == 589
          and observed == wanted, f"unexpected TLC graph: {len(nodes)} states, {len(observed)} edges")
    return observed


def live_actions():
    # The ordinary before/after plan. Two SDK binds and each all-voter
    # shutdown are barriers here. No consumer operation interleaves with them.
    for name in ("Work", "Audit", "Work", None, "Audit", "Work"):
        if name is None:
            yield from ("Stop", "Reopen", "Bind")
        else:
            yield from (verb + name for verb in ("Pull", "Apply", "Confirm"))


def walk(events):
    state = (0, 0, "Live")
    yield state
    transitions = {(src, name): dst for src, name, dst in expected_edges()}
    for event in events:
        state = transitions[state, event]
        yield state


def failures(pair, state):
    if state[2] == "Stopped":
        check(pair is None, "stopped replica returned a row")
        return set()
    check(len(pair) == 2 and all(len(row) == 8 for row in pair), "bad Rust observation")
    broken = set()
    for row, step in zip(pair, state[:2], strict=True):
        pulled, applied = (step + 2) // 3, (step + 1) // 3
        delivered, cursor, floor, floor_stream, pending, outstanding, identity, last = row
        if (delivered, cursor, pending, identity, last) != (pulled, pulled, COUNT - pulled, 1, pulled):
            broken.add("DeliveryOrder")
        if (floor, floor_stream, outstanding) != (applied, applied, pulled - applied):
            broken.add("AckPosition")
    return {"ColdResume"} if broken and state[2] == "Reopened" else broken


def replay(out, binary, actions, violated, edges=None):
    path = out / "replay.ndjson"
    with path.open("wb") as f, (out / "replay.log").open("wb") as log:
        subprocess.run([binary, "replay", *actions], stdout=f, stderr=log, check=True, timeout=60)
    replayed = [json.loads(line) for line in path.read_bytes().splitlines()]
    check([v["action"] for v in replayed] == ["Init", *actions], "truncated replay")
    states = list(walk(actions))
    for i, (record, state) in enumerate(zip(replayed, states, strict=True)):
        if i:
            check(tuple(record["progress"]) == state[:2], f"progress mismatch at step {i}")
            phase = {"live": "Live", "resumed": "Live", "stopped": "Stopped", "reopened": "Reopened"}
            check(phase[record["phase"]] == state[2], f"phase mismatch at step {i}")
            if edges is not None:
                check((states[i-1], record["action"], state) in edges, f"missing TLC step {i}")
        broken = failures(record["rows"], state)
        if state[2] == "Reopened" and not record["same_image"]:
            broken.add("ColdResume")
        expected = {violated} if violated and i == len(actions) else set()
        check(broken == expected, f"Rust replay disagrees with TLC at step {i}: {broken} != {expected}")
    return replayed


def link_receipts(out, replayed, live):
    if not live:
        return []
    sys.path.insert(0, str(HERE.parent / "go-r3-client"))
    from compare import compare, READERS

    check(len({d.resolve() for d in live}) == len(live), "duplicate run directory")
    links = []
    observations = [(i, r) for i, r in enumerate(replayed)
                    if r["action"] in ("Init", "Bind", "ConfirmWork", "ConfirmAudit")]
    for run in live:
        result = compare(run)
        events = [e for e in result["events"] if "positions" in e]
        matched = []
        for (index, row), e in zip(observations, events, strict=True):
            rows = row["rows"]
            check([e["positions"][reader] for reader in READERS] == [r[:6] for r in rows],
                  f"{run}: SDK and Rust state disagree at {index}")
            if "reader" in e:
                name = e["reader"]
                check(row["action"] == "Confirm" + name.title()
                      and e["ack"] == rows[READERS.index(name)][7]
                      and e["body"] == f"order-{e['ack']}", f"{run}: unexpected delivery at {index}")
            else:
                check(row["action"] == {"before": "Init", "resume": "Bind"}[e["bind"]], "binding order")
            matched.append({"step": index, "event": e})
        check(len(matched) == 7, "missing real SDK witness")
        links.append({"run": run.name, "client": result["client_sha256"],
                      "go": result["go_sha256"], "rust": result["rust_sha256"], "matched": matched})
    save(out / "live.json", links)
    return [v["run"] for v in links]


def link_disk(table, disk):
    if not disk:
        return 0
    from check_disk import read_prefixes
    rows = read_prefixes((disk / "disk.log").read_text())
    check(rows == json.loads((disk / "prefixes.json").read_bytes()), "disk artifact mismatch")
    sources = json.loads((disk / "input.json").read_bytes())
    check(sources["committed.rs"] == digest(HERE / "committed.rs"), "disk test out of date")
    check(sources["sources"] == source_hashes(ROOT), "disk and model used different product sources")
    for entry, actual in zip(table["states"], rows, strict=True):
        key = entry["key"]
        check(key == actual["key"] and [r[:6] for r in entry["current"]] == actual["rows"],
              f"disk prefix disagrees with application at {key}")
    return len(rows)


def run_case(tmp, target, out, originals, opts, jar, label):
    out.mkdir()
    table, binary = rust_table(tmp, target, out, originals, label)
    model(out, table)
    violated, trace = check_tlc(out, jar, opts.java, label)
    if violated:
        replay(out, binary, trace, violated)
        save(out / "finding.json", {"rule": violated, "actions": trace, "replayed": True})
        check(label in CONTROLS, f"finding in current source {violated}: {trace}, replayed at {out}")
        _, _, _, rule, length = CONTROLS[label]
        check(rule == violated and len(trace) == length, f"unexpected counterexample {violated}: {trace}")
        print(f"DETECTED {label} {violated} in {length} steps, Rust replay agrees: {' '.join(trace)}")
        return {"control": label, "violation": violated, "trace": trace}
    edges = graph(out)
    check(all(r["same"] and r["current"] == r["reopened"] for r in table["states"]),
          "out-of-model application checkpoint or observation mismatch")
    actions = list(live_actions())
    rows = replay(out, binary, actions, None, edges)
    matched = link_receipts(out, rows, opts.live)
    disk = link_disk(table, opts.disk)
    print(f"PASS {label}: 328 TLC states, {len(edges)} transitions, {len(actions)} replay steps, "
          f"{len(matched)} live pairs, {disk} disk prefixes")
    return {"case": label, "states": 328, "edges": len(edges), "actions": actions,
            "disk_prefixes": disk, "live_pairs": matched, "rows_sha256": digest(out / "rows.json")}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True, help="fresh output directory outside the checkout")
    ap.add_argument("--jar", type=Path, default=os.environ.get("TLA2TOOLS"), help="TLA+ tools v1.7.4")
    ap.add_argument("--java", default=os.environ.get("JAVA", "java"))
    ap.add_argument("--quick", action="store_true", help="skip deliberate errors and the final clean rebuild")
    ap.add_argument("--live", type=Path, nargs="+", help="paired SDK run directories to cross-check")
    ap.add_argument("--disk", type=Path, help="directory produced by check_disk.py on Linux")
    opts = ap.parse_args()
    os.umask(0o077)
    check(opts.jar is not None, "set TLA2TOOLS or supply --jar")
    jar = opts.jar.resolve(strict=True)
    check(digest(jar) == TLC, "unexpected TLA+ tools jar, use the pinned release")
    out = opts.out.resolve()
    check(not out.is_relative_to(ROOT), "choose an output outside the source tree")
    out.mkdir(parents=True)
    cases = ["clean"] if opts.quick else ["clean", *CONTROLS, "restored"]
    with tempfile.TemporaryDirectory(prefix="r3-proof-") as d:
        root = Path(d)
        tmp = root / "src"
        tmp.mkdir()
        copy_project(tmp)
        initial = source_hashes(ROOT)
        check(source_hashes(tmp) == initial, "failed to reproduce product sources in scratch")
        changes = [s.split()[1] for s in (HERE / "sync.sha256").read_text().splitlines()
                   if initial[s.split()[1]] != s.split()[0]]
        if changes:
            print("REVIEW model coverage for changed paths:", *changes)
        save(out / "inputs.json", {"sources": initial, "changed": changes, "jar": TLC,
                                  "probe": digest(HERE / "probe.rs")})
        target = Path(os.environ.get("CARGO_TARGET_DIR", root / "target")).resolve()
        originals = {f: (tmp / f).read_bytes() for f in (CONSUMER, REPLICA)}
        result = []
        for label in cases:
            result.append(run_case(tmp, target, out / label, originals, opts, jar, label))
        if not opts.quick:
            for f in ("sources.json", "rows.json", "RustRows.tla", "replay.ndjson", "graph.dot"):
                check(digest(out / "clean" / f) == digest(out / "restored" / f), f"restoration failed: {f}")
        check(source_hashes(tmp) == source_hashes(ROOT) == initial, "input changed during check")
        save(out / "summary.json", result)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise SystemExit(f"FAIL {exc}") from exc
