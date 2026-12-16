#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline audit of the standalone pull max_bytes completion increment."""
from collections import Counter
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
SOURCE = "c06a5d169ca97361fe62892b0d87c8c1bdec64b8"
TREE = "09de5ddb289bf732223fb4036014b72a863b4eb9"
BASE = "c6c13db801ddeba12fff17be7c2d5c3731ac3329"
GO = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD = "ee3cf0fd2c996d9187b43c1e6ae26887b9ca4498a842a1aa31c4defe8f9f50c2"
RUST = "4f8b8e166511a5196b27fccea73a59baa76c7e53d9bede6d227fc596241302aa"
ORACLE_SOURCE = "0045630c9d65e23d6173642b071d4c5d78d0de87"
GAPS = {"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
        "interop.writes_go_durable","replicas.failover"}
TIMED_OUT = {"count_completion", "headers_only", "independent_requests"}
EXPECTED = {
    "count_completion": {"body_and_header_cost":"exact","completion":409,"count":2,"remainder":"positive"},
    "exact_exhaustion": {"first":1,"next_request":2,"zero_budget_terminal_frames":0},
    "too_small": {"initial_remaining_count":2,"partial_remaining_bytes":73,"partial_remaining_count":1,
                  "retry_cursor":2,"too_small":409},
    "remaining_on_expiry": {"bytes_cost_exact":True,"expired":408,"pending_batch":2},
    "headers_only": {"completion":409,"headers_only":True,"original_bytes":1024,"projected_body":0},
    "independent_requests": {"first_status":"too small","requests":2,"second_seq":1,"second_status":"complete"},
}
CLIENT = {"binary_bytes_per_record":3841,"budget_messages":2,"byte_remainder_exact":True,
          "terminal":409,"resumed_stream_seq":3,"last_ack_floor":3}


def require(ok, why):
    if not ok:
        raise SystemExit("FAIL: " + why)


def digest(path):
    require(path.resolve().is_relative_to(ROOT), "receipt source path outside archive")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(folder, stem):
    return json.loads((folder / (stem + ".json")).read_bytes())


def main():
    report = read(HERE, "results")
    require((report["source"],report["source_tree"],report["base"],
             report["rust_sha256"],report["prior_rust_sha256"],report["go_sha256"])
            == (SOURCE,TREE,BASE,RUST,OLD,GO), "pinned source/binaries")
    require(report["full_parity"] is False and report["accepted_anneal"] is False, "scope")
    require(report["engine"] == {"passed":36,"failed":0,"ignored":0}, "JetStream test totals")
    reports = {"go","before","wire-1","wire-2","wire-3","client","baseline","extended","guard"}
    source_patterns = ("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
                       "parity/*.py","crates/nats-rust-jetstream/tests/engine.rs",
                       "tests/snapshot/pull_byte_budget_client.py","tests/snapshot/recovered_pause.py",
                       "tests/snapshot/public_api.py")
    sourcepaths = {str(f.relative_to(ROOT)) for pattern in source_patterns for f in ROOT.glob(pattern)}
    require(sourcepaths == set(report["sources"]), "bound source inventory")
    require(set(report["reports"]) == {f + ".json" for f in reports}, "report inventory")
    for key, expected in report["sources"].items():
        require(digest(ROOT / key) == expected, key + " source digest")
    for key, expected in report["reports"].items():
        require(digest(HERE / key) == expected, key + " report digest")
    for name, compiled in (("go",None),("before",OLD),("wire-1",RUST),("wire-2",RUST),("wire-3",RUST)):
        raw = read(HERE, name)
        require(raw["oracle_sha256"] == GO and raw["rust_sha256"] == compiled and
                raw["commit"] == ORACLE_SOURCE, name + " provenance")
        require(raw["byte_budget_probe_sha256"] == report["sources"]["parity/pull_byte_budget.py"],
                name + " exact wire fixture")
        cases = raw["cases"]
        require(set(cases) == {"pull_bytes." + k for k in EXPECTED}, name + " expected cases")
        statuses = Counter()
        for key, expected in EXPECTED.items():
            v = cases["pull_bytes." + key]
            label = name + "/" + key
            require(v["reference"]["observed"] == expected and "error" not in v["reference"],
                    label + " healthy reference")
            expected_status = ("ORACLE_OK" if compiled is None else
                               "CANDIDATE_ERROR" if compiled == OLD and key in TIMED_OUT else "MATCH")
            require(v["verdict"] == expected_status, label + " expected verdict")
            statuses[expected_status] += 1
            if expected_status == "CANDIDATE_ERROR":
                require(v["candidate"]["error"] == "TimeoutError: timed out", label + " old omitted frame")
            elif expected_status == "MATCH":
                require(v["candidate"]["observed"] == expected, label + " exact observation")
        require(raw["counts"] == statuses,name + " totals")
    client = read(HERE,"client")
    require((client["go_sha256"],client["rust_sha256"],client["nats_py"]) == (GO,RUST,"2.17.0"),
            "real client inputs")
    require(client["source_sha256"] == report["sources"]["tests/snapshot/pull_byte_budget_client.py"] and
            client["helper_sha256"] == report["sources"]["tests/snapshot/public_api.py"], "real client fixture")
    require(len(client["rows"]) == 4, "real client count")
    for n,row in enumerate(client["rows"],1):
        require(row["round"] == n and row["status"] == "MATCH" and row["go"] == row["rust"] == CLIENT,
                f"real client round {n}")
    for panel, size, gaps in (("baseline",83,GAPS),("extended",54,set())):
        a = read(HERE,panel)
        b = read(HERE.parent / "cumulative-ack-sync",panel)
        require(a["rust_sha256"] == RUST and b["rust_sha256"] == OLD and
                a["oracle_sha256"] == b["oracle_sha256"] == GO and
                a["harness_sha256"] == b["harness_sha256"] and
                a["cases"].keys() == b["cases"].keys() and len(a["cases"]) == size, panel + " fixed panel")
        require({k for k,v in a["cases"].items() if v["verdict"] != "MATCH"} == gaps, panel + " exact gaps")
        for k,v in a["cases"].items():
            require("observed" in v["reference"] and "error" not in v["reference"] and
                    v["verdict"] == b["cases"][k]["verdict"], k + " reference and unchanged verdict")
            if k not in gaps:
                require(v["candidate"]["observed"] == v["reference"]["observed"] ==
                        b["cases"][k]["candidate"]["observed"], k + " unchanged observation")
    guard = read(HERE,"guard")
    require(guard["rust_sha256"] == RUST and guard["reference_sha256"] == GO and
            guard["no_added_or_removed_paths"] and not guard["raw_interoperability"],
            "fail-closed Go directory guard")
    print("Verified pull byte-budget: 18 comparison results, 4 real-client rounds and 132/137 unchanged panel.")


if __name__ == "__main__":
    main()
