#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check one archived run. For fresh broker traffic use verification/check.py."""
import hashlib
import json
from pathlib import Path
import re

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
GO = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD = "5c071ab80c2137b599d53b155372da28660dc988776dbb682edec7d908bf83af"
RUST = "3488a9fd5b74da86fb5113ea51143bbbe8d78b6f82372c27338b5d4c8119de8f"
RUNTIME = "292faf30fce4889245801797020f9078f8210d45"
FIXTURE = "tests/snapshot/default_js_domain.py"
SOURCE = {"src/config.rs", "src/lib.rs", FIXTURE, "verification/check.py", "parity/config_surface.py",
          "parity/option_surface.py", "parity/inventory.json", "Cargo.lock"}
REPORTS = {"go-controls.json", "before.json", "first.json", "registered.json", "summary.json",
           "surface-before.json", "surface-after.json", "baseline.json", "extended.json", "guard.json"}
GAPS = {"interop.reads_go_store", "interop.writes_go_store", "interop.reads_go_durable",
        "interop.writes_go_durable", "replicas.failover"}
CASES = {"global", "east_with_mapping", "west", "unspecified", "explicit_global_map", "empty_domain",
         "empty_config", "reload_validation", "leaf_to_remote_domain", "leaf_remote_kv", "leaf_remote_object"}


def need(condition, detail):
    if not condition:
        raise SystemExit("FAIL: " + detail)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(filename):
    return json.loads((HERE / filename).read_bytes())


def live():
    original = {row["case"]: row["go"] for row in read("go-controls.json")["rows"]}
    need(set(original) == CASES, "reference cases")
    need(original["global"]["deliveries"]["$KV.BUCKET.k.v"] == "$JS.HUB.API.$KV.BUCKET.k.v"
         and original["east_with_mapping"]["deliveries"]["$JS.API.INFO"] == "$JS.East1.API.INFO"
         and original["west"]["deliveries"]["$JS.API.INFO"] == "$JS.West2.API.INFO"
         and original["unspecified"]["deliveries"]["$JS.API.INFO"] == "$JS.API.INFO"
         and original["explicit_global_map"]["deliveries"]["orders.in"] == "orders.out"
         and original["empty_domain"]["legacy_warning"] is True
         and original["empty_config"]["legacy_warning"] is False, "mapping controls")
    need(original["reload_validation"] == {"same": 0, "change": 3, "added_empty": 3, "removed": 3}
         and original["leaf_to_remote_domain"] == {"default_domain": "HUB", "explicit_domain": "HUB",
             "stream": "LINES", "sequence": 1, "app_payload": "order-07", "hub_payload": "order-07"}
         and original["leaf_remote_kv"] == {"bucket": "SETTINGS", "revision": 1,
             "app_value": "green", "hub_value": "green"}
         and original["leaf_remote_object"] == {"bucket": "DOC", "name": "fox", "size": 7,
             "hub_object": "foxjump"}, "remote domain controls")
    for name, sha256, status, rounds in [
        ("go-controls.json", None, "ORACLE_OK", 1), ("before.json", OLD, "CANDIDATE_ERROR", 1),
        ("first.json", RUST, "MATCH", 1), ("registered.json", RUST, "MATCH", 3),
    ]:
        data = read(name)
        need((data["go_sha256"], data["rust_sha256"], data["nats_py"], data["fixture_sha256"])
             == (GO, sha256, "2.17.0", sha(ROOT / FIXTURE)), name + " inputs")
        rows = data["rows"]
        need(len(rows) == rounds * len(CASES) and {(r["round"], r["case"]) for r in rows} ==
             {(i, case) for i in range(1, rounds + 1) for case in CASES}, name + " rounds")
        for r in rows:
            need(r["status"] == status and "go_error" not in r and r["go"] == original[r["case"]],
                 name + " oracle behavior")
            if sha256 == RUST:
                need(r["rust"] == r["go"] and "rust_error" not in r, name + " comparison")
            elif sha256 == OLD:
                need('unknown or unsupported field "default_js_domain"' in r["rust_error"], name + " cause")


def gates():
    summary = read("summary.json")
    chosen = {k for k, v in summary["checks"].items() if v["status"] != "SKIPPED"}
    need(summary["source_commit"] == RUNTIME and summary["tracked_dirty"] is False
         and summary["runner_sha256"] == sha(ROOT / "verification/check.py")
         and summary["status"] == "PASS_WITH_EXPECTED_GAPS" and summary["exit"] == 0
         and summary["oracle"]["sha256"] == GO and summary["candidate"]["sha256"] == RUST
         and chosen == {"runner-policy", "wire-harness-policy", "cargo-workspace", "wire-core",
                        "wire-cli", "wire-jetstream", "baseline", "extended", "go-store-refusal",
                        "default-js-domain"}, "selected real gates")
    checks = summary["checks"]
    need(all(checks[k]["status"] == ("EXPECTED_GAP" if k == "baseline" else "PASS") for k in chosen),
         "registered gate results")
    need(set(checks["default-js-domain"]["cases"]) == {f"{i}:{c}" for i in (1, 2, 3) for c in CASES}
         and {k for k, v in checks["baseline"]["cases"].items() if v["status"] == "EXPECTED_GAP"} == GAPS,
         "registered cases and known gaps")
    cargo = "\n".join(checks["cargo-workspace"]["test_result_lines"])
    need([sum(map(int, re.findall(r"(\d+) " + s, cargo))) for s in ("passed", "failed", "ignored")]
         == [162, 0, 10], "Rust workspace tests")
    for name, count, gaps in (("baseline.json", 83, GAPS), ("extended.json", 54, set())):
        data = read(name)
        old = read("../dial-reports/" + name)
        rows = data["cases"]
        need(data["rust_sha256"] == RUST and data["oracle_sha256"] == GO
             and data["harness_sha256"] == old["harness_sha256"]
             and len(rows) == count and rows.keys() == old["cases"].keys()
             and {k for k, v in rows.items() if v["verdict"] != "MATCH"} == gaps, name + " fixed panel")
        for key, row in rows.items():
            prev = old["cases"][key]
            need(row["verdict"] == prev["verdict"], key + " unchanged verdict")
            if key not in gaps:
                need(row["candidate"]["observed"] == row["reference"]["observed"] ==
                     prev["candidate"]["observed"], key + " fixed observations")
    guard = read("guard.json")
    need(guard["rust_sha256"] == RUST and guard["reference_sha256"] == GO
         and guard["no_added_or_removed_paths"] is True and guard["raw_interoperability"] is False
         and guard["go_next_publish_sequence"] == 3, "foreign store refusal only")


def surface():
    old, new = read("surface-before.json"), read("surface-after.json")
    for report, candidate in ((old, OLD), (new, RUST)):
        need(report["oracle_sha256"] == GO and report["rust_sha256"] == candidate
             and report["option_surface_sha256"] == sha(ROOT / "parity/option_surface.py")
             and report["config_surface_sha256"] == sha(ROOT / "parity/config_surface.py")
             and report["inventory_sha256"] == sha(ROOT / "parity/inventory.json"), "surface inputs")
    need(old["by_suite"] == {"settings": {"MATCH": 76, "CANDIDATE_ERROR": 25}}
         and new["by_suite"] == {"options": {"MATCH": 65},
                                 "settings": {"MATCH": 77, "CANDIDATE_ERROR": 24}}, "config examples")
    a, b = old["cases"], new["cases"]
    need(len(a) == 101 and len(b) == 166 and set(a) == {k for k in b if k.startswith("settings.")}
         and {k for k in a if a[k]["verdict"] != b[k]["verdict"]} == {"settings.default_js_domain"}
         and b["settings.default_js_domain"]["verdict"] == "MATCH", "single change in config inventory")


def main():
    m = read("manifest.json")
    need(m["source"] == RUNTIME and m["tree"] == "7d4360569a2b0fd7c5b4b8926a60d443941f542d"
         and m["base_tree"] == "9fa4939ae703646a6e26b51a9317453cf2e6ed8b", "source identity")
    for label, root, files in (("sources", ROOT, SOURCE), ("reports", HERE, REPORTS)):
        need(set(m[label]) == files, label + " inventory")
        for name, digest in m[label].items():
            need(sha(root / name) == digest, name + " digest")
    live()
    gates()
    surface()
    print("Verified 11 failing-before, 44 matching-after domain observations; 77/101 config, 132/137 fixed.")


if __name__ == "__main__":
    main()
