#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline audit of the standalone JetStream historical replay increment."""
from collections import Counter
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
SOURCE="0bc2a653dbce4c6e26ff57b1ca50315c1e1e1162"
TREE="85e8a0515a7219534923f12faaf635564257d1c8"
BASE="b15c78a3178ecc5f581996d7f9e2839b72ea00e6"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD="4f8b8e166511a5196b27fccea73a59baa76c7e53d9bede6d227fc596241302aa"
RUST="b748d3f2f428c2b192c542898f9a0bb79453a668371e70856502d84896de8e42"
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}
SIMPLE_FILE="tests/snapshot/replay_original.py"
CASES={
    "pull_vs_instant":{"pull":[1,2,3],"preserved_gaps":2,"instant_contrast":True},
    "on_new_request":{"late_first":True,"clock_not_anchored_to_create":True,"separate_requests":2},
    "push":{"push":[1,2,3],"preserved_gaps":2,"acks_none":True},
    "live_tail":{"history_paced":True,"empty_changeover":404,"live_immediate":[3,4]},
    "orderly_restart":{"graceful_restart":True,"first_unread":[2,3],"ack_floor":3,"pacing_restarted":True},
    "selected_before_expiry":{"initially_admitted_count":2,"second_arrived_after_deadline":True,"ack_floor":2},
    "immutable":{"code":500,"err_code":10012,"description":"replay policy can not be updated"},
}
PRECISION={"short_gaps":{"messages":8,"preserved_short_history":True},
           "independent_core":{"independent_core_completed_before_historical_message":True}}
ARCHIVE={"format":"native-v1","restored_original":True,"resumed":[2,3],"kept_witness":True,
         "explicit_portable_error":10063}
FILES={
    "go-control","old","scored","go-precision","precision","archive",
    "baseline","extended","guard","pull-regression","ack-regression",
}
PATTERNS=("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
          "crates/nats-rust-jetstream/tests/engine.rs","parity/*.py","tests/snapshot/replay_original*.py",
          "tests/snapshot/public_api.py","tests/snapshot/recovered_pause.py","tests/snapshot/cumulative_ack_sync.py")


def need(ok, label):
    if not ok:
        raise SystemExit("FAIL: "+label)


def read(name, parent=HERE):
    return json.loads((parent/(name+".json")).read_bytes())


def sha(path):
    need(path.resolve().is_relative_to(ROOT),"path outside source archive")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def ticks(v, live=False):
    measured=v["actual_ms"]; source=v["source_ms"]
    need(len(measured)==len(source)+1 and 0<=measured[0]<=201,"immediate first data frame")
    for got,want in zip(measured[1:],source):
        need(want>=144,"stored fixture gap")
        need(0<=got<=131 if live else max(34,want-56)<=got<=want+201,"recorded timing window")


def check_timing(key,t):
    if key=="pull_vs_instant":
        ticks(t["original"]);ticks(t["instant"],live=True)
    elif key=="live_tail":
        ticks(t["history"]);ticks(t["live"],live=True)
    elif key=="on_new_request":
        ticks(t["first"])
        need(t["source_ms"]-56<=t["second_request_to_data_ms"]<=t["source_ms"]+201,"each request paces")
    elif key=="short_gaps":
        need(94<=t["stored_ms"]<=351 and t["stored_ms"]-41<=t["delivered_ms"]<=t["stored_ms"]+106,
             "independent short-gap timer")
    elif key=="independent_core":
        need(0<=t["core_ms"]<=276 and t["historic_ms"]>=374 and t["core_ms"]<t["historic_ms"],
             "unrelated Core did not wait for history")
    elif key!="immutable":
        ticks(t)


def compare(report, key, cases, rounds, compiled, expected_status, check):
    need(report["go_sha256"]==GO and report["rust_sha256"]==compiled,key+" exact binaries")
    rows=report["rows"]
    need(len(rows)==len(cases)*rounds and
         {(r["round"],r["case"]) for r in rows}=={(i,k) for i in range(1,rounds+1) for k in cases},
         key+" expected cases")
    for r in rows:
        n=r["case"]
        need(r["go"]==cases[n] and r["status"]==expected_status and "go_error" not in r,key+"/"+n)
        check(n,r["go_timing"])
        if expected_status=="MATCH":
            need(r["rust"]==r["go"] and "rust_error" not in r,key+" exact projections")
            check(n,r["rust_timing"])
        elif expected_status=="CANDIDATE_ERROR":
            need("unsupported replay policy" in r["rust_error"],key+" previous unsupported")


def main():
    m=read("results")
    need((m["source"],m["source_tree"],m["base"],m["rust_sha256"],m["prior_rust_sha256"],m["go_sha256"])
         ==(SOURCE,TREE,BASE,RUST,OLD,GO),"exact source provenance")
    need(m["engine"]=={"passed":39,"failed":0,"ignored":0} and m["accepted_anneal"] is False
         and m["full_parity"] is False,"crate results and scope")
    need(set(m["reports"])=={f+".json" for f in FILES},"report set")
    need(set(m["sources"])=={str(f.relative_to(ROOT)) for p in PATTERNS for f in ROOT.glob(p)},
         "bound source set")
    for f,h in m["sources"].items():
        need(sha(ROOT/f)==h,f+" source digest")
    for f,h in m["reports"].items():
        need(sha(HERE/f)==h,f+" report digest")
    for key,rounds,exe,status in (("go-control",3,None,"ORACLE_OK"),("old",1,OLD,"CANDIDATE_ERROR"),
                                  ("scored",4,RUST,"MATCH")):
        d=read(key)
        need(d["fixture_sha256"]==m["sources"][SIMPLE_FILE] and d["nats_py"]=="2.17.0",key+" official client")
        compare(d,key,CASES,rounds,exe,status,check_timing)
    for key,rounds,exe,status in (("go-precision",3,None,"ORACLE_OK"),("precision",4,RUST,"MATCH")):
        d=read(key)
        need(d["source_sha256"]==m["sources"]["tests/snapshot/replay_original_precision.py"] and
             d["helper_sha256"]==m["sources"][SIMPLE_FILE],key+" exact fixture")
        compare(d,key,PRECISION,rounds,exe,status,check_timing)
    archive=read("archive")
    need(archive["rust_sha256"]==RUST and archive["nats_py"]=="2.17.0"
         and archive["source_sha256"]==m["sources"]["tests/snapshot/replay_original_archive.py"]
         and archive["helper_sha256"]==m["sources"][SIMPLE_FILE],"native archive scope")
    need([r["round"] for r in archive["rows"]]==[1,2,3],"native archive rounds")
    for r in archive["rows"]:
        need(r["status"]=="PASS" and r["observed"]==ARCHIVE,"native archive data")
        ticks(r["timing"])
    for panel,size,gaps in (("baseline",83,GAPS),("extended",54,set())):
        a=read(panel); b=read(panel,HERE.parent/"pull-byte-budget")
        need(a["rust_sha256"]==RUST and b["rust_sha256"]==OLD and
             a["oracle_sha256"]==b["oracle_sha256"]==GO and a["harness_sha256"]==b["harness_sha256"] and
             a["cases"].keys()==b["cases"].keys() and len(a["cases"])==size,panel+" exact inputs")
        need({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==gaps,panel+" remaining gaps")
        for k,v in a["cases"].items():
            need("observed" in v["reference"] and v["verdict"]==b["cases"][k]["verdict"],k+" healthy reference")
            if k not in gaps:
                need(v["candidate"]["observed"]==v["reference"]["observed"]==
                     b["cases"][k]["candidate"]["observed"],k+" unchanged projection")
    byte=read("pull-regression")
    ack=read("ack-regression")
    need(byte["rust_sha256"]==RUST and byte["oracle_sha256"]==GO and byte["counts"]=={"MATCH":6}
         and byte["byte_budget_probe_sha256"]==m["sources"]["parity/pull_byte_budget.py"],"byte-budget regression")
    need(ack["rust_sha256"]==RUST and ack["go_sha256"]==GO and
         ack["fixture_sha256"]==m["sources"]["tests/snapshot/cumulative_ack_sync.py"] and
         Counter(r["status"] for r in ack["rows"])=={"MATCH":4},"ordinary cumulative ACK regression")
    g=read("guard")
    need(g["rust_sha256"]==RUST and g["reference_sha256"]==GO and not g["raw_interoperability"]
         and g["no_added_or_removed_paths"],"Go store guard")
    print("Verified 36 ReplayOriginal comparisons, 3 native archive passes, 10 adjacent checks, 132/137 fixed.")


if __name__=="__main__":
    main()
