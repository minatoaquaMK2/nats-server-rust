#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit saved dial-report evidence; does not start a server."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
BASE = "5e13ab551031cb0d1e6e139ed09f0a63301b9443"
RUNTIME = "6d361a4ace9c1872c2d94ad951780aa8d43df444"
SOURCE = "5e4a697829ae09009638574f49b29fe32a4b7ef6"
TREE = "d238999b23a71817561dc6b56728664036832444"
RUST = "4d6c1ae4492e5ce82e80b8a7d2251527b45d63b91509fb27886e84f376d50d8e"
OLD = "10c7fcf434843f208ea0c461827bb8162f042bc57335cd01be9cc1bc3294573e"
PREVIOUS_PANEL = "2bf29080bcbe1e3d9085c69d6f3ada02f8adf008864587df03a25f8588adb61f"
GO = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
GAP_IDS = {"interop.reads_go_durable", "interop.writes_go_durable", "interop.reads_go_store",
           "interop.writes_go_store", "replicas.failover"}
TWO_OPTIONS = {"settings.connect_error_reports", "settings.reconnect_error_reports"}
GATES = {"runner-policy", "wire-harness-policy", "cargo-workspace", "wire-core", "wire-cli",
         "wire-jetstream", "baseline", "extended", "go-store-refusal", "route-failure-reports",
         "edge-failure-reports"}
ROUTE = "tests/snapshot/route_failure_reports.py"
EDGE = "tests/snapshot/edge_failure_reports.py"
RUNNER = "verification/check.py"
SOURCES = {ROUTE, EDGE, RUNNER, "parity/option_surface.py", "parity/config_surface.py",
           "crates/nats-rust-routes/src/dial_report.rs", "crates/nats-rust-routes/src/lib.rs",
           "crates/nats-rust-routes/src/mesh.rs", "crates/nats-rust-routes/src/leaf.rs",
           "crates/nats-rust-routes/src/gateway.rs", "src/broker.rs", "src/config.rs", "src/main.rs", "src/lib.rs"}
REPORTS = {"go-controls.json", "before.json", "route-scored.json", "edge-scored.json",
           "route-registered.json", "edge-registered.json", "surface-before.json",
           "surface-after.json", "baseline.json", "extended.json", "guard.json", "merged.json",
           "first-attempt.json", "first-attempt-baseline.json"}
PATTERN = ["ERR", "DBG", "ERR", "DBG"]
ROUTE_ROWS = {
    "defaults": {"startup": ["ERR", "DBG", "DBG", "DBG"], "reload": None,
                 "reconnect": ["ERR"] * 4, "existing_client_survived": True, "routed_roundtrips": 2},
    "reload_and_reconnect": {
        "startup": PATTERN, "reconnect": PATTERN,
        "reload": {"preserved_count": True, "new_cadence": True},
        "existing_client_survived": True, "routed_roundtrips": 2,
    },
}
EDGE_ROWS = {name: {"startup": PATTERN, "core_client": "alive"}
             for name in ("leaf_startup", "gateway_startup")}


def need(cond, why):
    if not cond:
        raise SystemExit("FAIL: " + why)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(name, folder=HERE):
    return json.loads((folder / name).read_bytes())


def live(name, sha, status, edge=False):
    r = read(name)
    expected = EDGE_ROWS if edge else ROUTE_ROWS
    need((r["go_sha256"], r["rust_sha256"], r["nats_py"], r["fixture_sha256"])
         == (GO, sha, "2.17.0", digest(ROOT / (EDGE if edge else ROUTE))), name + " exact inputs")
    if edge:
        need(r["helper_sha256"] == digest(ROOT / ROUTE), name + " route helper digest")
    need(len(r["rows"]) == 2 and {x["case"] for x in r["rows"]} == set(expected), name + " case ids")
    for row in r["rows"]:
        case = row["case"]
        need(row["round"] == 1 and row["status"] == status and row["go"] == expected[case]
             and "go_error" not in row, case + " defined oracle behavior")
        if sha == RUST:
            need(row["rust"] == row["go"] and "rust_error" not in row, case + " exact projection")
        elif sha == OLD:
            need(row["rust_error"].startswith("TimeoutError"), case + " prior failure")


def surface():
    old, new = read("surface-before.json"), read("surface-after.json")
    need(old["rust_sha256"] == OLD and new["rust_sha256"] == RUST, "surface candidate digests")
    for p in (old, new):
        need(p["oracle_sha256"] == GO and p["reference"] == "v2.15.4"
             and p["commit"] == "0045630c9d65e23d6173642b071d4c5d78d0de87", "surface oracle")
    for key in ("harness_sha256", "option_surface_sha256", "config_surface_sha256",
                "inventory_sha256", "neutral_examples", "tag_object"):
        need(old[key] == new[key], "unmodified " + key)
    need(new["option_surface_sha256"] == digest(ROOT / "parity/option_surface.py")
         and new["config_surface_sha256"] == digest(ROOT / "parity/config_surface.py"),
         "option and config fixture digests")
    need(old["by_suite"] == {"settings": {"MATCH": 74, "CANDIDATE_ERROR": 27}}
         and new["by_suite"] == {"options": {"MATCH": 65}, "settings": {"MATCH": 76, "CANDIDATE_ERROR": 25}},
         "inventory counts")
    a, b = old["cases"], new["cases"]
    opts = {key for key in b if key.startswith("options.")}
    need(len(a) == 101 and len(opts) == 65 and set(a) == set(b) - opts, "unchanged inventory")
    need({k for k in a if a[k]["verdict"] != b[k]["verdict"]} == TWO_OPTIONS
         and all(a[k]["verdict"] == "CANDIDATE_ERROR" and b[k]["verdict"] == "MATCH"
                 for k in TWO_OPTIONS), "only these two settings newly accepted")
    need(all(a[k]["reference"]["observed"] == b[k]["reference"]["observed"] for k in a)
         and all(b[k]["reference"]["observed"] == b[k]["candidate"]["observed"]
                 for k in b if b[k]["verdict"] == "MATCH"), "exact accepted surface projections")


def panels():
    for name, n, known in (("baseline.json", 83, GAP_IDS), ("extended.json", 54, set())):
        a, b = read(name), read(name, HERE.parent / "consumer-inactivity")
        need((a["rust_sha256"], b["rust_sha256"], a["oracle_sha256"], b["oracle_sha256"])
             == (RUST, PREVIOUS_PANEL, GO, GO) and a["harness_sha256"] == b["harness_sha256"]
             and a["cases"].keys() == b["cases"].keys() and len(a["cases"]) == n, name + " pinned sets")
        need({k for k, v in a["cases"].items() if v["verdict"] != "MATCH"} == known, name + " expected gaps")
        for k, v in a["cases"].items():
            p = b["cases"][k]
            need(v["verdict"] == p["verdict"] and "observed" in v["reference"], k + " unchanged verdict")
            if k not in known:
                need(v["candidate"]["observed"] == v["reference"]["observed"] ==
                     p["candidate"]["observed"], k + " unchanged observed projection")


def merged():
    r = read("merged.json")
    active = {k: v for k, v in r["checks"].items() if v["status"] != "SKIPPED"}
    need(r["source_commit"] == SOURCE and r["tracked_dirty"] is False and r["exit"] == 0
         and r["status"] == "PASS_WITH_EXPECTED_GAPS" and r["candidate"]["sha256"] == RUST
         and r["oracle"]["sha256"] == GO and r["runner_sha256"] == digest(ROOT / RUNNER)
         and active.keys() == GATES and all(v["status"] == ("EXPECTED_GAP" if k == "baseline" else "PASS")
                                          for k, v in active.items()), "all combined selected gates")
    need({k for k, v in active["baseline"]["cases"].items() if v["status"] == "EXPECTED_GAP"} == GAP_IDS
         and set(active["route-failure-reports"]["cases"]) == {f"1:{name}" for name in ROUTE_ROWS}
         and set(active["edge-failure-reports"]["cases"]) == {f"1:{name}" for name in EDGE_ROWS}, "classified cases")
    original = read("first-attempt.json")
    failed = {k: v for k, v in original["checks"].items() if v["status"] == "FAIL"}
    need(original["candidate"]["sha256"] == RUST and original["oracle"]["sha256"] == GO
         and original["source_commit"] == SOURCE and original["exit"] == 1
         and set(failed) == {"baseline"}
         and {k for k, v in failed["baseline"]["cases"].items() if v["status"] == "FAIL"}
         == {"interop.reads_go_durable"}, "preserved initial missing guard diagnostic")
    recv = read("first-attempt-baseline.json")
    refused = recv["cases"]["interop.reads_go_durable"]
    need(recv["rust_sha256"] == RUST and recv["oracle_sha256"] == GO
         and recv["counts"] == {"MATCH": 78, "CANDIDATE_ERROR": 5}
         and refused["verdict"] == "CANDIDATE_ERROR"
         and refused["candidate"]["error"].startswith("ConnectionResetError:"), "original socket-level receipt")


def main():
    m = read("manifest.json")
    need((m["base"], m["runtime"], m["source"], m["source_tree"], m["rust_sha256"],
          m["prior_rust_sha256"], m["reference_sha256"]) == (BASE, RUNTIME, SOURCE, TREE, RUST, OLD, GO),
         "manifest inputs")
    need(set(m["sources"]) == SOURCES and set(m["reports"]) == REPORTS, "artifact inventory")
    for area, folder in (("sources", ROOT), ("reports", HERE)):
        for name, sha in m[area].items():
            need(digest(folder / name) == sha, name + " digest")
    for name, sha, status, edge in (
        ("go-controls.json", None, "ORACLE_OK", False), ("before.json", OLD, "CANDIDATE_ERROR", False),
        ("route-scored.json", RUST, "MATCH", False), ("edge-scored.json", RUST, "MATCH", True),
        ("route-registered.json", RUST, "MATCH", False), ("edge-registered.json", RUST, "MATCH", True),
    ):
        live(name, sha, status, edge)
    surface()
    panels()
    guard = read("guard.json")
    need(guard["rust_sha256"] == RUST and guard["reference_sha256"] == GO and guard["exit"] == 1
         and guard["no_added_or_removed_paths"] is True and guard["raw_interoperability"] is False
         and guard["go_ack_floor_before_and_after_rejection"] == 1 and guard["go_next_delivery_sequence"] == 2
         and guard["go_next_publish_sequence"] == 3, "same foreign-store refusal")
    merged()
    print("Verified eight live comparisons, 74->76/101 config examples and 132/137 unchanged fixed observations.")


if __name__ == "__main__":
    main()
