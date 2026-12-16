#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline audit for the bounded ordinary JetStream pull wire contract."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
SOURCE="176c6c7fd815b80fa9c4c3943298a477732e3b45"
TREE="e4aa6a6183bae5a5de5d3ede55b72838eec903af"
BASE="c6ed191bb1495e4bc04b678843314cd8e22010e8"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD="eb709acb563a9bca326c1064c2e2066fe4d765827aa34fb92433920f3e066ebe"
RUST="ffc6d3a9dc81c9473c456eaf28911e1287fddaf9a6ff5280082db435fb141c21"
FIXTURE="tests/snapshot/pull_request_limits.py"
PATTERNS=("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
          FIXTURE,"tests/snapshot/public_api.py","tests/snapshot/recovered_pause.py","parity/*.py")
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}
FILESET={"go-control","old","scored","baseline","extended","guard","byte-regression"}


def need(ok, label):
    if not ok:
        raise SystemExit("FAIL: "+label)


def read(name,folder=HERE):
    return json.loads((folder/(name+".json")).read_bytes())


def hashfile(p):
    need(p.resolve().is_relative_to(ROOT),"improper receipt path")
    return hashlib.sha256(p.read_bytes()).hexdigest()


def conflict(description):
    return {"Status":"409","Description":description}


LIMIT_BATCH=conflict("Exceeded MaxRequestBatch of 2")
LIMIT_TIME=conflict("Exceeded MaxRequestExpires of 250ms")
LIMIT_BYTES=conflict("Exceeded MaxRequestMaxBytes of 4096")
EXPECT={
    "batch":{"request":LIMIT_BATCH,"legacy_count":LIMIT_BATCH,"exact_batch":[1,2],
             "resume":[3],"final":[3,3,0,0,0]},
    "expires":{"request":LIMIT_TIME,"exact":1,"omitted":2,
               "timed_out":{"Status":"408","Description":"Request Timeout",
                            "Nats-Pending-Messages":"1","Nats-Pending-Bytes":"0"},"final":[2,2,0,0,0]},
    "bytes":{"request":LIMIT_BYTES,"record_too_big":"Message Size Exceeds MaxBytes",
             "normal_completion":"Batch Completed","budget_after_count_is_exact":True,
             "omitted_budget":[2],"final":[2,2,0,0,0]},
    "precedence":{"precedence":[LIMIT_BATCH,LIMIT_TIME,LIMIT_BYTES],
                  "bad_input_status":"400","good":1,"final":[1,1,0,0,0]},
    "duration_format":{"formats":[{"limit_ns":n,**conflict("Exceeded MaxRequestExpires of "+s)}
        for n,s in [(1234000,"1.234ms"),(1250000000,"1.25s"),(60300004005,"1m0.300004005s"),
                    (3661000000000,"1h1m1s"),(3600000000001,"1h0m0.000000001s")]]},
    "waiting_unchanged":{"ordinary_wait_bound":conflict("Exceeded MaxWaiting"),
                         "existing_waiter_received":1,"quota_reusable":[2],"final":[2,2,0,0,0]},
    "ack_then_next":{"chained_pull":conflict("Exceeded MaxRequestBatch of 1"),
                     "resume":[2],"final":[2,2,0,0,0]},
}


def prior(obj):
    # For the old binary only the admission conflict frame was different.
    if isinstance(obj,list):
        return [prior(o) for o in obj]
    if not isinstance(obj,dict):
        return obj
    for field,display in (("max_batch","MaxRequestBatch"),("max_expires","MaxRequestExpires"),
                          ("max_bytes","MaxRequestMaxBytes")):
        if obj.get("Status")=="409" and obj["Description"].startswith("Exceeded "+display+" of "):
            return {**obj,"Status":"400","Description":"exceeded consumer "+field}
    return {k:prior(v) for k,v in obj.items()}


def main():
    m=read("results")
    need((m["source"],m["source_tree"],m["base"],m["rust_sha256"],m["old_rust_sha256"],m["go_sha256"])
         ==(SOURCE,TREE,BASE,RUST,OLD,GO),"exact input binaries and source")
    need(m["engine"]=={"passed":43,"failed":0,"ignored":0} and not m["accepted_anneal"]
         and not m["full_parity"],"crate and proof scope")
    need(set(m["reports"])=={n+".json" for n in FILESET},"exact report collection")
    need(set(m["sources"])=={str(f.relative_to(ROOT)) for p in PATTERNS for f in ROOT.glob(p)},"bound sources")
    for f,v in m["sources"].items():
        need(hashfile(ROOT/f)==v,f+" exact source")
    for f,v in m["reports"].items():
        need(hashfile(HERE/f)==v,f+" exact report")
    for name,rounds,binary in (("go-control",2,None),("old",1,OLD),("scored",4,RUST)):
        d=read(name)
        need((d["go_sha256"],d["rust_sha256"],d["nats_py"])==(GO,binary,"2.17.0") and
             d["fixture_sha256"]==m["sources"][FIXTURE] and
             d["helper_sha256"]==m["sources"]["tests/snapshot/public_api.py"],name+" exact probes")
        need(len(d["rows"])==rounds*len(EXPECT) and
             {(r["round"],r["case"]) for r in d["rows"]}=={(n,k) for n in range(1,rounds+1) for k in EXPECT},
             name+" complete case set")
        for row in d["rows"]:
            k=row["case"]; ref=EXPECT[k]
            need(row["go"]==ref and "go_error" not in row,name+"/"+k+" pinned reference behavior")
            if binary==RUST:
                need(row["status"]=="MATCH" and row["rust"]==ref,k+" exact result")
            elif binary==OLD:
                known=prior(ref); verdict="MATCH" if known==ref else "DIFFERENT"
                need(row["status"]==verdict and row["rust"]==known,k+" prior wire-only behavior")
            else:
                need(row["status"]=="ORACLE_OK",k+" healthy control")
    budgets=read("byte-regression")
    need(budgets["oracle_sha256"]==GO and budgets["rust_sha256"]==RUST and
         budgets["byte_budget_probe_sha256"]==m["sources"]["parity/pull_byte_budget.py"] and
         budgets["counts"]=={"MATCH":6},"ordinary byte-budget regression")
    for panel,size,gaps in (("baseline",83,GAPS),("extended",54,set())):
        a=read(panel); b=read(panel,HERE.parent/"last-per-subject")
        need(a["rust_sha256"]==RUST and b["rust_sha256"]==OLD and
             a["oracle_sha256"]==b["oracle_sha256"]==GO and a["harness_sha256"]==b["harness_sha256"] and
             len(a["cases"])==size and a["cases"].keys()==b["cases"].keys(),panel+" exact fixed inputs")
        need({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==gaps,panel+" exact known gaps")
        for k,v in a["cases"].items():
            need("observed" in v["reference"] and v["verdict"]==b["cases"][k]["verdict"],k+" unchanged verdict")
            if k not in gaps:
                need(v["reference"]["observed"]==v["candidate"]["observed"]==
                     b["cases"][k]["candidate"]["observed"],k+" unchanged observation")
    guard=read("guard")
    need(guard["rust_sha256"]==RUST and guard["reference_sha256"]==GO and
         guard["no_added_or_removed_paths"] and not guard["raw_interoperability"],"unchanged store guard")
    print("Verified 28 bounded-pull comparisons, 6 budget checks and 132/137 fixed projections unchanged.")


if __name__=="__main__":
    main()
