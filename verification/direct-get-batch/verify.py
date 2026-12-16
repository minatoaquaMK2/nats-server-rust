#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline audit for bounded, read-only standalone JetStream Direct Get pages."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
SOURCE="23a22d50388c97e96cd038f8d13b7905f3bd0d00"
TREE="f1fac1ff2e1d0a253c6d9f6f9e4278bd336f069d"
BASE="25bdad23c29fe04c748ba7d3e194094ea82e4523"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD="ffc6d3a9dc81c9473c456eaf28911e1287fddaf9a6ff5280082db435fb141c21"
RUST="a8fc544111ee1619a4e6774cf35f629bb17ee8df9fa0c1340c0a65b6f54e4a23"
FIXTURE="tests/snapshot/direct_get_batch.py"
PATTERNS=("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
          "tests/snapshot/direct_get_batch.py","tests/snapshot/public_api.py",
          "tests/snapshot/recovered_pause.py","parity/*.py")
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}
TOPICS=("events.keep.a","events.other","events.keep.b","events.keep.a",
        "events.other","events.keep.deep.path","events.keep.c","events.keep.a")
COMPACT=("events.keep.a","events.keep.b","events.keep.a","events.keep.b","events.keep.c","events.other")


def need(ok,label):
    if not ok:
        raise SystemExit("FAIL: "+label)


def read(stem, folder=HERE):
    return json.loads((folder/(stem+".json")).read_bytes())


def sha(p):
    need(p.resolve().is_relative_to(ROOT),"source outside archive")
    return hashlib.sha256(p.read_bytes()).hexdigest()


def page(nums, remaining, topics=TOPICS, *, unary=False):
    seqs=[];prev=0
    total=len(nums)+remaining
    for n in nums:
        row={"stream_seq":n,"topic":topics[n-1],"timestamp_matches_store":True,"original_header":"violet"}
        total-=1
        if not unary:
            row.update(pending=total,previous=prev)
        seqs.append(row)
        prev=n
    end=None if unary else {"Status":"204","Description":"EOB","Nats-Num-Pending":str(remaining),
                            "Nats-Last-Sequence":str(prev)}
    return {"records":seqs,"terminal":end}


NOT_FOUND={"records":[],"terminal":{"Status":"404","Description":"Message Not Found"}}
UNSUPPORTED={"records":[],"terminal":{"Status":"408","Description":"Bad Request"}}
EXPECTED={
    "wildcard_resume":{"inclusive_filtered":page([3,4],2),"resumed":page([7,8],0),"unchanged":True},
    "compacted_holes":{"exact_hole":NOT_FOUND,"skips_compacted_holes":page([3,4,5,6],0,COMPACT),"unchanged":True},
    "byte_threshold":{"first_cost":297,"one_byte_budget":page([1],3),"exact_cost":page([1],3),"one_above":page([1,2],2)},
    "no_results":{"unmatched_filter":NOT_FOUND,"beyond_tail":NOT_FOUND},
    "batch_zero_one":{"stock_unary":1,"zero":page([1],0,unary=True),"one":page([1],2)},
    "file_restart":{"restart":page([1,3,4],0),"durable_unchanged":True,"first_normal_pull":1},
}


def main():
    m=read("results")
    need((m["source"],m["source_tree"],m["base"],m["rust_sha256"],m["prior_rust_sha256"],m["go_sha256"])
         ==(SOURCE,TREE,BASE,RUST,OLD,GO),"exact production and executable identities")
    need(m["engine"]=={"passed":45,"failed":0,"ignored":0} and not m["full_parity"] and
         not m["accepted_anneal"],"bounded scope and crate tests")
    need(set(m["reports"])=={f+".json" for f in ("go","old","scored","baseline","extended","guard")},
         "exact reports")
    need(set(m["sources"])=={str(f.relative_to(ROOT)) for p in PATTERNS for f in ROOT.glob(p)},
         "complete exact source inventory")
    for k,v in m["sources"].items():
        need(sha(ROOT/k)==v,k+" fixture or source")
    for k,v in m["reports"].items():
        need(sha(HERE/k)==v,k+" report")
    for name,num,binary,status in (("go",2,None,"ORACLE_OK"),("old",1,OLD,"DIFFERENT"),("scored",4,RUST,"MATCH")):
        d=read(name)
        need((d["go_sha256"],d["rust_sha256"],d["nats_py"])==(GO,binary,"2.17.0") and
             d["fixture_sha256"]==m["sources"][FIXTURE] and
             d["helper_sha256"]==m["sources"]["tests/snapshot/public_api.py"],name+" real client inputs")
        need(len(d["rows"])==num*len(EXPECTED) and
             {(r["round"],r["case"]) for r in d["rows"]}=={(n,k) for n in range(1,num+1) for k in EXPECTED},
             name+" all rows")
        for r in d["rows"]:
            key=r["case"]; g=EXPECTED[key]
            need(r["status"]==status and r["go"]==g and "go_error" not in r,key+" exact reference")
            if binary==RUST:
                need(r["rust"]==g and "rust_error" not in r,key+" exact new data and EOB")
            elif binary==OLD:
                old={k:UNSUPPORTED if isinstance(v,dict) and k!="exact_hole" else v for k,v in g.items()}
                need(r["rust"]==old,key+" earlier unsupported batch")
    for panel,count,failed in (("baseline",83,GAPS),("extended",54,set())):
        a=read(panel); b=read(panel,HERE.parent/"pull-request-limits")
        need(a["rust_sha256"]==RUST and b["rust_sha256"]==OLD and
             a["oracle_sha256"]==b["oracle_sha256"]==GO and
             a["harness_sha256"]==b["harness_sha256"] and len(a["cases"])==count and
             a["cases"].keys()==b["cases"].keys(),panel+" same fixed input")
        need({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==failed,panel+" known gaps")
        for k,v in a["cases"].items():
            need("observed" in v["reference"] and v["verdict"]==b["cases"][k]["verdict"],k+" unchanged verdict")
            if k not in failed:
                need(v["candidate"]["observed"]==v["reference"]["observed"]==
                     b["cases"][k]["candidate"]["observed"],k+" unchanged fixed projection")
    g=read("guard")
    need(g["rust_sha256"]==RUST and g["reference_sha256"]==GO and
         g["no_added_or_removed_paths"] and not g["raw_interoperability"],"unchanged nonmutating store guard")
    print("Verified 24 Direct Get batch comparisons and 132/137 unchanged fixed projections.")


if __name__=="__main__":
    main()
