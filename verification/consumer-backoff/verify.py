#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline audit for the standalone consumer timeout schedule follow-on."""
from collections import Counter
from pathlib import Path
import hashlib,json
ROOT=Path(__file__).resolve().parent.parent.parent
HERE=Path(__file__).resolve().parent
SOURCE="1660a62e2aaec23b5517970485dd47196cddca19"
BASE="bd9ed01998a7d5343523e444904b64d363bf6c9c"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
PREV="86fa0c3ea2979ee3d591af1b2169bb490445049542d810bf40c972ff4e88d6cd"
CANDIDATE="03066cacfcb813e72deff01d4e2df8be8f75301e3cc61c47dd83d2678901bc69"
CASES={"config","paced_tail","independent","restart","progress_and_nak","max_deliver"}
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}


def need(ok, label):
    if not ok:
        raise SystemExit("FAIL: "+label)


def read(f):
    return json.loads((HERE/(f+".json")).read_bytes())


def sha(p):
    need(p.resolve().is_relative_to(ROOT),"unsafe manifest path")
    return hashlib.sha256(p.read_bytes()).hexdigest()


def main():
    m=read("results")
    need((m["source"],m["base"],m["go_sha256"],m["prior_rust_sha256"],m["rust_sha256"])==
         (SOURCE,BASE,GO,PREV,CANDIDATE),"executable/revision identity")
    need(not m["full_parity"] and not m["accepted_anneal"],"scope claim")
    for f,x in m["sources"].items():
        need(sha(ROOT/f)==x,f)
    for f,x in m["reports"].items():
        need(sha(HERE/f)==x,f)
    need(set(m["reports"])=={"before.json","scored.json","go-first.json","go-stable.json","archive.json",
                              "archive-initial.json","baseline.json","extended.json","guard.json"},"report inventory")
    sources=m["sources"]
    need({"Cargo.toml","Cargo.lock","crates/nats-rust-jetstream/src/backoff.rs",
          "tests/snapshot/consumer_backoff.py","tests/snapshot/consumer_backoff_archive.py"}<=
         sources.keys(),"runtime/fixture inventory")
    b=read("before"); fresh=read("scored"); g=read("go-stable"); first=read("go-first")
    need(first["rust_sha256"] is None and first["go_sha256"]==GO and
         Counter(row["status"] for row in first["rows"])=={"ORACLE_OK":5,"ORACLE_ERROR":1} and
         any(row["case"]=="restart" and row["status"]=="ORACLE_ERROR" for row in first["rows"]),
         "retain preflight timing miss unscored")
    by={}
    for doc,expected,size,expected_status in [(g,None,1,"ORACLE_OK"),(b,PREV,1,"CANDIDATE_ERROR"),
                                               (fresh,CANDIDATE,3,"MATCH")]:
        need(doc["rust_sha256"]==expected and doc["go_sha256"]==GO and doc["nats_py"]=="2.17.0"
             and doc["script_sha256"]==sources["tests/snapshot/consumer_backoff.py"],"control identity")
        cases=doc["rows"]
        need(len(cases)==6*size and {(x["round"],x["case"]) for x in cases}==
             {(i,c) for i in range(1,size+1) for c in CASES},"NATS test cases")
        for row in cases:
            k=row["case"]
            need(row["status"]==expected_status and "go_error" not in row,k)
            need(by.setdefault(k,row["go"])==row["go"],k+" Go control")
            if expected_status=="MATCH":
                need(row["rust"]==row["go"],k+" comparison")
            if expected_status=="CANDIDATE_ERROR":
                need("rust_error" in row,k+" prior outcome")
    need(by["paced_tail"]["attempts"]==[1,2,3,4] and by["paced_tail"]["schedule_ns"]==[210000000,540000000,540000000]
         and by["restart"]["pending_after_restart"]==1 and by["restart"]["attempt"]==3
         and by["progress_and_nak"]["immediate_nak_attempt"]==4 and by["max_deliver"]["next_status"]==408,
         "retry, timeout, progress, ACK and restored phase")
    initial=read("archive-initial")
    need(initial["rust_sha256"]==CANDIDATE and len(initial["rows"])==3
         and all(x["status"]=="ERROR" and "elapsed" in x["error"] for x in initial["rows"]),
         "record the original native timing fixture failure")
    archive=read("archive")
    need(archive["rust_sha256"]==CANDIDATE and archive["nats_py"]=="2.17.0" and
         archive["fixture_sha256"]==sources["tests/snapshot/consumer_backoff_archive.py"],"archive identity")
    n=archive["rows"]
    need(len(n)==3 and [x["round"] for x in n]==[1,2,3] and
         all(x["status"]=="PASS" and x["observed"]=={
             "receipt_boundary":"terminal_restore_ack_then_sigkill","default":"native-v1",
             "explicit_go_error":10063,"attempt_after_restore":3,"ack_floor":1} for x in n),"native archive boundary")
    for panel, count, gaps in (("baseline",83,GAPS),("extended",54,set())):
        r=read(panel)
        need((r["rust_sha256"],r["oracle_sha256"])==(CANDIDATE,GO) and len(r["cases"])==count
             and {k for k,v in r["cases"].items() if v["verdict"]!="MATCH"}==gaps,panel)
        for k,v in r["cases"].items():
            need("observed" in v["reference"] and "error" not in v["reference"],"control "+k)
            if k in gaps:
                need(v["verdict"]=="CANDIDATE_ERROR","gap "+k)
            else:
                need(v["reference"]["observed"]==v["candidate"]["observed"],"projection "+k)
    guard=read("guard")
    need(guard["rust_sha256"]==CANDIDATE and guard["reference_sha256"]==GO
         and guard["no_added_or_removed_paths"] and not guard["raw_interoperability"],"raw store guard")
    need(m["rust_jetstream_tests"]=={"passed":32,"failed":0,"ignored":0},"Rust crate tests")
    print("Verified BackOff receipts: 18 ordinary Go/Rust comparisons, 3 native archive checks, fixed 132/137.")


if __name__=="__main__":
    main()
