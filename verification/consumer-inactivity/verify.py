#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify saved pull inactivity evidence; does not start any broker."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
BASE="a4ea80c037ca9257446c3d285140e98e74e2ff69"
SOURCE="ac507c77cf021a38abdf54c6ad2745a7ca024490"
TREE="c22fde8176af00e3b71686219c2c240fa000b711"
RUST="2bf29080bcbe1e3d9085c69d6f3ada02f8adf008864587df03a25f8588adb61f"
OLD="d27f95928f96aaa89f6bc9e0c4134d8992e35b5f4a92a7479cae4e3fa40691db"
PREVIOUS_PANEL="67ad5530b931fe2095bc879998a01a39d7c83152c163405d52c53cbd29b2b73c"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
FIXTURE="tests/snapshot/consumer_inactivity.py"
HELPER="tests/snapshot/public_api.py"
KNOWN={"interop.reads_go_durable","interop.writes_go_durable","interop.reads_go_store",
       "interop.writes_go_store","replicas.failover"}
GATES={"runner-policy","wire-harness-policy","cargo-workspace","wire-core","wire-cli","wire-jetstream",
       "baseline","extended","go-store-refusal","consumer-inactivity","backoff","pull-caps",
       "replay-original","archive-portable"}
REPORTS={"go-controls.json","before.json","scored.json","registered.json",
         "baseline.json","extended.json","guard.json","merged.json"}
SOURCES={FIXTURE,HELPER,"tests/snapshot/recovered_pause.py","verification/check.py",
         "crates/nats-rust-jetstream/src/consumer.rs","crates/nats-rust-jetstream/src/consumer/inactivity_tests.rs",
         "crates/nats-rust-jetstream/src/lib.rs","crates/nats-rust-jetstream/src/snapshot.rs","Cargo.lock","Cargo.toml"}
CASES={
    "pending_ack_horizon":{
        "unacked_alive_through_ack_and_idle_window":True,"removed_durably":True,
        "other_consumer_unchanged":True,"retained_stream_messages":1,
    },
    "ack_restarts_idle":{
        "confirmed_ack_floor":1,"cleanup_did_not_wait_for_old_ack_deadline":True,
        "other_consumer_unchanged":True,
    },
    "pull_timeout_restarts_idle":{
        "kept_unexpired_wait":True,"expiration_status":"408","timeout_restarted_grace":True,
        "other_consumer_unchanged":True,
    },
}
OLD_ERRORS={
    "pending_ack_horizon":"unacked work disappeared during the ACK window",
    "ack_restarts_idle":"worker must be able to ACK within its allowed window",
    "pull_timeout_restarts_idle":"expired pull should start new idle grace",
}
TIMING={
    "pending_ack_horizon":("removed_ms",2980,4880),
    "ack_restarts_idle":("removed_after_ack_ms",330,2230),
    "pull_timeout_restarts_idle":("removed_after_scheduled_expiry_ms",330,2230),
}


def need(condition,message):
    if not condition:
        raise SystemExit("FAIL: "+message)


def h(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(name,folder=HERE):
    return json.loads((folder/name).read_bytes())


def real_case(row,key):
    case=row["case"]
    need(row[key]==CASES[case],case+" exact observed behavior")
    field,early,late=TIMING[case]
    timing=row[key+"_timing"]
    need(set(timing)=={field} and early<=timing[field]<=late,case+" bounded time observation")


def main():
    manifest=read("manifest.json")
    need((manifest["base"],manifest["source"],manifest["source_tree"],manifest["rust_sha256"],
          manifest["prior_rust_sha256"],manifest["reference_sha256"])==(BASE,SOURCE,TREE,RUST,OLD,GO),
         "checkpoint and executable identifiers")
    need(set(manifest["sources"])==SOURCES and set(manifest["reports"])==REPORTS,"artifact inventory")
    for name,digest in manifest["sources"].items():
        need(h(ROOT/name)==digest,name+" source digest")
    for name,digest in manifest["reports"].items():
        need(h(HERE/name)==digest,name+" report digest")
    for name,dig,repeat,verdict in (("go-controls.json",None,2,"ORACLE_OK"),
            ("before.json",OLD,1,"CANDIDATE_ERROR"),("scored.json",RUST,3,"MATCH"),
            ("registered.json",RUST,1,"MATCH")):
        r=read(name)
        need((r["go_sha256"],r["rust_sha256"],r["nats_py"],r["fixture_sha256"],r["helper_sha256"])
             ==(GO,dig,"2.17.0",h(ROOT/FIXTURE),h(ROOT/HELPER)),name+" exact execution inputs")
        keys={(x["round"],x["case"]) for x in r["rows"]}
        need(keys=={(i,k) for i in range(1,repeat+1) for k in CASES}
             and len(r["rows"])==len(keys),name+" all cases and rounds")
        for row in r["rows"]:
            need(row["status"]==verdict and "go_error" not in row,name+" expected outcome")
            real_case(row,"go")
            if dig==RUST:
                real_case(row,"rust")
            elif dig==OLD:
                need(OLD_ERRORS[row["case"]] in row.get("rust_error",""),row["case"]+" prior gap explained")

    for name,n,gaps in (("baseline.json",83,KNOWN),("extended.json",54,set())):
        a,b=read(name),read(name,HERE.parent/"portable-replay")
        need((a["rust_sha256"],b["rust_sha256"],a["oracle_sha256"],b["oracle_sha256"])
             ==(RUST,PREVIOUS_PANEL,GO,GO) and a["harness_sha256"]==b["harness_sha256"]
             and a["cases"].keys()==b["cases"].keys() and len(a["cases"])==n,name+" pinned panels")
        need({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==gaps,name+" known gaps")
        for k,v in a["cases"].items():
            need(v["verdict"]==b["cases"][k]["verdict"] and "observed" in v["reference"],k+" unchanged verdict")
            if k not in gaps:
                need(v["candidate"]["observed"]==v["reference"]["observed"]==
                     b["cases"][k]["candidate"]["observed"],k+" unchanged projection")
    guard=read("guard.json")
    need(guard["rust_sha256"]==RUST and guard["reference_sha256"]==GO and guard["no_added_or_removed_paths"]
         and guard["raw_interoperability"] is False,"retained foreign-store refusal")
    merged=read("merged.json")
    gates={k:v for k,v in merged["checks"].items() if v["status"]!="SKIPPED"}
    need(merged["source_commit"]==SOURCE and merged["tracked_dirty"] is False and merged["exit"]==0
         and merged["status"]=="PASS_WITH_EXPECTED_GAPS" and merged["candidate"]["sha256"]==RUST
         and merged["oracle"]["sha256"]==GO and merged["runner_sha256"]==h(ROOT/"verification/check.py")
         and gates.keys()==GATES and all(v["status"]==("EXPECTED_GAP" if k=="baseline" else "PASS")
                                       for k,v in gates.items()),"full scoped and quick regression")
    lines=gates["cargo-workspace"]["test_result_lines"]
    need(any("38 passed; 0 failed" in row for row in lines) and any("14 passed; 0 failed" in row for row in lines),
         "52 JetStream crate tests")
    need(len(gates["consumer-inactivity"]["cases"])==3,"new fixture registered and run")
    print("Verified 12 idle-lifecycle comparisons, 6 pinned controls and 132/137 unchanged fixed projections.")


if __name__=="__main__":
    main()
