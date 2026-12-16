#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit initial DeliverLastPerSubject floors and unchanged live boundaries."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
SOURCE="57c1d113b9f00febbb56c4e7adf1e918a32b333c"
TREE="e55021ddf966df8e6b0b2a573d6bfaeebb011d63"
BASE="b81f8328065e59c2f4538a37180bc6c5e43f3681"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
PREV="b748d3f2f428c2b192c542898f9a0bb79453a668371e70856502d84896de8e42"
RUST="eb709acb563a9bca326c1064c2e2066fe4d765827aa34fb92433920f3e066ebe"
FIXTURE="tests/snapshot/last_per_subject_boundary.py"
PATTERNS=("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
          "crates/nats-rust-jetstream/tests/engine.rs","parity/*.py",FIXTURE,
          "tests/snapshot/public_api.py","tests/snapshot/recovered_pause.py",
          "tests/snapshot/replay_original.py")
KNOWN={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
       "interop.writes_go_durable","replicas.failover"}


def require(condition, description):
    if not condition:
        raise SystemExit("FAIL: "+description)


def obs(d, s=None, pending=0):
    if s is None:
        s=d
    return {"delivered":[d,s],"floor":[d,s],"num_pending":pending,"num_ack_pending":0}


def load(path):
    return json.loads(path.read_bytes())


def read(stem, folder=HERE):
    return load(folder/(stem+".json"))


def sha(path):
    require(path.resolve().is_relative_to(ROOT),"receipt path outside archive")
    return hashlib.sha256(path.read_bytes()).hexdigest()


EXPECTED={
 "wildcard_with_buffered_live":{
     "create":obs(0,3,2),"initial":obs(0,3,2),"first":[4],"middle":obs(1,4,3),
     "last":[5],"boundary":obs(2,5,2),"live":[7,8],"final":obs(4,8),
 },
 "multiple_filters":{
     "create":obs(0,2,3),"history":[3,5,6],"finished":obs(3,6),"live":[8,9],"final":obs(5,9),
 },
 "initially_unmatched":{
     "create":obs(0,2),"before":obs(0,2),"empty_tail":obs(0,2),"live":[4,5],"final":obs(2,5),
 },
 "compacted_stream":{
     "create":obs(0,0,2),"history":[3,5],"boundary":obs(2,5),"live":[7],"final":obs(3,7),
 },
 "orderly_restart":{
     "create":obs(0,3,2),"before_restart":obs(1,4,1),"restored":obs(1,4,1),
     "remaining_history":[5],"boundary":obs(2,5),"live":[7],"final":obs(3,7),
 },
 "ack_none_floor":{
     "create":obs(0,3,2),"history":[4,5],"boundary":obs(2,5),"live":[7],"final":obs(3,7),
 },
}
OLD_GAPS={"wildcard_with_buffered_live":{"create","initial"},"multiple_filters":{"create"},
          "initially_unmatched":{"create","before","empty_tail"},"compacted_stream":set(),
          "orderly_restart":{"create"},"ack_none_floor":{"create"}}


def main():
    out=read("results")
    require((out["source"],out["source_tree"],out["base"],out["rust_sha256"],
              out["previous_rust_sha256"],out["go_sha256"])==(SOURCE,TREE,BASE,RUST,PREV,GO),
             "exact inputs")
    require(out["engine"]=={"passed":41,"failed":0,"ignored":0} and
             out["full_parity"] is False and out["accepted_anneal"] is False,"crate and scope")
    require(set(out["sources"])=={str(f.relative_to(ROOT)) for pattern in PATTERNS for f in ROOT.glob(pattern)},
             "exact source inventory")
    require(set(out["reports"])=={n+".json" for n in ("go-first","old","scored","baseline","extended","guard",
                                                   "replay-regression")},"exact reports")
    for key,value in out["sources"].items():
        require(sha(ROOT/key)==value,key+" digest")
    for key,value in out["reports"].items():
        require(sha(HERE/key)==value,key+" digest")
    for name,binary,rounds in (("go-first",None,2),("old",PREV,1),("scored",RUST,4)):
        d=read(name)
        require((d["go_sha256"],d["rust_sha256"],d["nats_py"])==(GO,binary,"2.17.0"),
                name+" matcher inputs")
        require(d["fixture_sha256"]==out["sources"][FIXTURE] and
                 d["helper_sha256"]==out["sources"]["tests/snapshot/public_api.py"],name+" exact fixture")
        rows=d["rows"]
        require(len(rows)==rounds*len(EXPECTED) and
                {(r["round"],r["case"]) for r in rows}=={(i,k) for i in range(1,rounds+1) for k in EXPECTED},
                 name+" complete cases")
        for row in rows:
            k=row["case"];ref=EXPECTED[k];label=name+"/"+k
            require(row["go"]==ref and "go_error" not in row,label+" healthy exact reference")
            if binary is None:
                require(row["status"]=="ORACLE_OK",label+" oracle")
            elif binary==RUST or not OLD_GAPS[k]:
                require(row["status"]=="MATCH" and row["rust"]==ref,label+" exact correct result")
            else:
                candidate=row["rust"]
                require(row["status"]=="DIFFERENT" and candidate.keys()==ref.keys(),label+" prior mismatch")
                require({p for p in ref if ref[p]!=candidate[p]}==OLD_GAPS[k],label+" only initial positions changed")
                for p in OLD_GAPS[k]:
                    require(candidate[p]==obs(0,0,ref[p]["num_pending"]),label+" previous incorrect initial floor")
    for name,size,gaps in (("baseline",83,KNOWN),("extended",54,set())):
        a=read(name)
        b=read(name,HERE.parent/"replay-original")
        require(a["oracle_sha256"]==b["oracle_sha256"]==GO and
                 a["rust_sha256"]==RUST and b["rust_sha256"]==PREV and a["harness_sha256"]==b["harness_sha256"] and
                 len(a["cases"])==size and a["cases"].keys()==b["cases"].keys(),name+" fixed cases from same harness")
        require({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==gaps,name+" exact gaps")
        for k,v in a["cases"].items():
            require("observed" in v["reference"] and v["verdict"]==b["cases"][k]["verdict"],k+" unchanged verdict")
            if k not in gaps:
                require(v["reference"]["observed"]==v["candidate"]["observed"]==
                        b["cases"][k]["candidate"]["observed"],k+" unchanged observation")
    g=read("guard")
    require(g["rust_sha256"]==RUST and g["reference_sha256"]==GO and g["no_added_or_removed_paths"]
             and not g["raw_interoperability"],"nonmutation of raw Go directory")
    replay=read("replay-regression")
    require(replay["go_sha256"]==GO and replay["rust_sha256"]==RUST and replay["nats_py"]=="2.17.0" and
             replay["fixture_sha256"]==out["sources"]["tests/snapshot/replay_original.py"] and
             {r["case"] for r in replay["rows"]}=={"pull_vs_instant","live_tail"} and
             len(replay["rows"])==2 and all(r["status"]=="MATCH" for r in replay["rows"]),
             "real client replay regression")
    print("Verified 24 last-per-subject comparisons, 2 replay regressions and 132/137 unchanged fixed results.")


if __name__=="__main__":
    main()
