#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline audit for the same-consumer cumulative ACK reply increment."""
from collections import Counter
from pathlib import Path
import hashlib,json
ROOT=Path(__file__).resolve().parent.parent.parent
HERE=Path(__file__).resolve().parent
SOURCE="066ca51bb049dcec72da33b7b7debf0cdfd4149e"
BASE="1f10d5c4046b0e21bc7d5180d971b41241b93a4b"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
PREV="29a9498ba551cbec969acb9b3e88dd422d75054062bb63e7b52fdf01ac42e9a4"
CANDIDATE="ee3cf0fd2c996d9187b43c1e6ae26887b9ca4498a842a1aa31c4defe8f9f50c2"
EXPECTED={
 "two_readers":{"readers":2,"after_cumulative":[2,2,0,1],"settled_ack":"confirmed","next_stream":3},
 "interest_retention":{"team_floor":2,"held_by_another_consumer":3,"retained_after_its_ack":2,
                       "duplicate_confirmation":"no retention change"},
 "orderly_restart":{"graceful_restart":True,"restore_floor":2,"older_confirmed":True,"next_stream":3},
 "stream_local":{"matching_consumer_names":True,"first_stream_floor":2,"other_stream_floor":1},
}
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}


def need(ok,label):
    if not ok:
        raise SystemExit("FAIL: "+label)


def read(name):
    return json.loads((HERE/(name+".json")).read_bytes())


def sha(p):
    need(p.resolve().is_relative_to(ROOT),"invalid receipt path")
    return hashlib.sha256(p.read_bytes()).hexdigest()


def main():
    m=read("results")
    need((m["source"],m["base"],m["go_sha256"],m["prior_rust_sha256"],m["rust_sha256"])==
         (SOURCE,BASE,GO,PREV,CANDIDATE),"source and binary identity")
    need(not m["full_parity"] and not m["accepted_anneal"],"bounded scope")
    for f,h in m["sources"].items():
        need(sha(ROOT/f)==h,f)
    for f,h in m["reports"].items():
        need(sha(HERE/f)==h,f)
    need(set(m["reports"])=={"before.json","scored.json","baseline.json","extended.json","guard.json"},
         "reports inventory")
    sourcepaths={"Cargo.toml","Cargo.lock","tests/snapshot/cumulative_ack_sync.py",
                 "tests/snapshot/recovered_pause.py","tests/snapshot/public_api.py"}
    for p in ("src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml","parity/*_cases.py"):
        sourcepaths.update(str(x.relative_to(ROOT)) for x in ROOT.glob(p))
    need(sourcepaths<=m["sources"].keys(),"bound source set")
    for name,compiled,repeat,status in (("before",PREV,1,"CANDIDATE_ERROR"),("scored",CANDIDATE,4,"MATCH")):
        d=read(name)
        need(d["go_sha256"]==GO and d["rust_sha256"]==compiled and
             d["nats_py"]=="2.17.0" and
             d["fixture_sha256"]==m["sources"]["tests/snapshot/cumulative_ack_sync.py"],name+" exact inputs")
        rows=d["rows"]
        need(len(rows)==repeat*len(EXPECTED) and
             {(x["round"],x["case"]) for x in rows}=={(n,k) for n in range(1,repeat+1) for k in EXPECTED},
             name+" scenarios")
        for row in rows:
            k=row["case"]
            need(row["status"]==status and row["go"]==EXPECTED[k],k+" Go control")
            if status=="MATCH":
                need(row["rust"]==row["go"],k+" identical comparison")
            else:
                need(row["rust_error"]=="TimeoutError: nats: timeout",k+" prior timeout")
    need(m["jetstream_tests"]=={"passed":35,"failed":0,"ignored":0},"crate totals")
    for panel,size,gaps in (("baseline",83,GAPS),("extended",54,set())):
        r=read(panel);cases=r["cases"]
        need(r["oracle_sha256"]==GO and r["rust_sha256"]==CANDIDATE and len(cases)==size and
             {k for k,v in cases.items() if v["verdict"]!="MATCH"}==gaps,panel)
        for k,v in cases.items():
            need("observed" in v["reference"] and "error" not in v["reference"],k+" Go control")
            if k in gaps:
                need(v["verdict"]=="CANDIDATE_ERROR",k+" known remaining difference")
            else:
                need(v["candidate"]["observed"]==v["reference"]["observed"],k+" matched")
    guard=read("guard")
    need(guard["rust_sha256"]==CANDIDATE and guard["reference_sha256"]==GO
         and guard["no_added_or_removed_paths"] and not guard["raw_interoperability"],"Go store guard")
    print("Verified 16 same-consumer confirmed-ACK results. Fixed parity remains 132/137.")


if __name__=="__main__":
    main()
