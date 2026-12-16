#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit ordinary timestamp-selected Direct Get pages against the pinned oracle."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
SOURCE="dfd36c66bca3220c771d9ed82bd5d76415be88d5"
TREE="eb512beb022c385c001d8ab615e496d85aa3cd3f"
BASE="b741515c3b97e186fba9da8aed695fbdeb03d567"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD="a8fc544111ee1619a4e6774cf35f629bb17ee8df9fa0c1340c0a65b6f54e4a23"
RUST="60467a6e505cbf5d41db471a9659d2803b1eb951d3a88cfa54d86210c78ea0bf"
FIXTURE="tests/snapshot/direct_get_start_time.py"
BATCH="tests/snapshot/direct_get_batch.py"
PATTERNS=("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
          FIXTURE,BATCH,"tests/snapshot/public_api.py","tests/snapshot/recovered_pause.py","parity/*.py")
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}
TOPICS=("events.keep.a","events.other","events.keep.b","events.keep.a",
        "events.other","events.keep.deep.path","events.keep.c","events.keep.a")
FILE_TOPICS=("events.keep.a","events.keep.b","events.keep.a","events.keep.b","events.other")


def need(ok,label):
    if not ok:
        raise SystemExit("FAIL: "+label)


def read(name,folder=HERE):
    return json.loads((folder/(name+".json")).read_bytes())


def h(p):
    need(p.resolve().is_relative_to(ROOT),"improper report path")
    return hashlib.sha256(p.read_bytes()).hexdigest()


def page(sequence, remaining=None, topics=TOPICS):
    rows=[];prev=0;left=None if remaining is None else len(sequence)+remaining
    for n in sequence:
        o={"stream_seq":n,"topic":topics[n-1],"timestamp_matches_store":True,"original_header":"violet"}
        if left is not None:
            left-=1
            o.update(pending=left,previous=prev)
        rows.append(o)
        prev=n
    term=None if remaining is None else {"Status":"204","Description":"EOB","Nats-Num-Pending":str(remaining),
                                         "Nats-Last-Sequence":str(prev)}
    return {"records":rows,"terminal":term}


def fail(code,label):
    return {"records":[],"terminal":{"Status":str(code),"Description":label}}


MISSING=fail(404,"Message Not Found")
BAD=fail(408,"Bad Request")
MALFORMED=fail(408,"Malformed Request")
EXPECTED={
 "exact_boundaries":{"before_first":page([1]),"exact":page([3]),"one_ns_later":page([4]),"ordinary_pre_epoch":page([1])},
 "filter_and_continuation":{"window":page([4,7],1),"byte_boundary":page([4],2),
                           "unary_filter":page([4]),"sequence_resume":page([8],0)},
 "offset_equivalence":{"west":page([4],2),"east":page([4],2),"utc":page([4],2),"later_local":page([5])},
 "empty_and_future":{"empty":MISSING,"one_at_exact":page([1],0),"future_unary":MISSING,"future_batch":MISSING},
 "compacted_file_restart":{"starts_after_compaction_hole":page([3,4,5],0,FILE_TOPICS),
                           "later_than_retained_tail":MISSING,"durable_not_advanced":True,"restored":True},
 "ordinary_validation":{"seq_conflict":BAD,"last_conflict":BAD,"bad_date":MALFORMED,
                        "bad_type":MALFORMED,"null_unary":page([2])},
}


def main():
    m=read("results")
    need((m["source"],m["source_tree"],m["base"],m["rust_sha256"],m["prior_rust_sha256"],m["go_sha256"])
         ==(SOURCE,TREE,BASE,RUST,OLD,GO),"exact inputs")
    need(not m["accepted_anneal"] and not m["full_parity"] and
         m["engine"]=={"passed":46,"failed":0,"ignored":0},"bounded gate and crate tests")
    need(set(m["sources"])=={str(f.relative_to(ROOT)) for p in PATTERNS for f in ROOT.glob(p)}, "all source inputs")
    need(set(m["reports"])=={n+".json" for n in ("go","old","scored","batch-regression","baseline","extended","guard")},
         "exact report set")
    for f,x in m["sources"].items():
        need(h(ROOT/f)==x,f+" exact source")
    for f,x in m["reports"].items():
        need(h(HERE/f)==x,f+" exact report")
    for name,n,binary,status in (("go",2,None,"ORACLE_OK"),("old",1,OLD,"DIFFERENT"),("scored",4,RUST,"MATCH")):
        d=read(name)
        need((d["go_sha256"],d["rust_sha256"],d["nats_py"])==(GO,binary,"2.17.0") and
             d["fixture_sha256"]==m["sources"][FIXTURE] and d["direct_fixture_sha256"]==m["sources"][BATCH] and
             d["helper_sha256"]==m["sources"]["tests/snapshot/public_api.py"],name+" exact probes")
        rows=d["rows"]
        need(len(rows)==n*len(EXPECTED) and
             {(r["round"],r["case"]) for r in rows}=={(i,k) for i in range(1,n+1) for k in EXPECTED},
             name+" complete rounds")
        for r in rows:
            key=r["case"]
            ref=EXPECTED[key]
            need(r["status"]==status and r["go"]==ref and "go_error" not in r,key+" healthy exact Go")
            if binary==RUST:
                need(r["rust"]==ref and "rust_error" not in r,key+" matched observable selector")
            elif binary==OLD:
                wanted={k:BAD if isinstance(v,dict) and k!="sequence_resume" else v for k,v in ref.items()}
                need(r["rust"]==wanted,key+" old unsupported time path")
    q=read("batch-regression"); expected=read("go",HERE.parent/"direct-get-batch")
    control={r["case"]:r["go"] for r in expected["rows"] if r["round"]==1}
    need(q["go_sha256"]==GO and q["rust_sha256"]==RUST and q["fixture_sha256"]==m["sources"][BATCH] and
         len(q["rows"])==6 and {r["case"] for r in q["rows"]}==set(control),"existing sequential batch report")
    for r in q["rows"]:
        need(r["status"]=="MATCH" and r["go"]==r["rust"]==control[r["case"]],r["case"]+" unchanged batch")
    for kind,count,known in (("baseline",83,GAPS),("extended",54,set())):
        a=read(kind); b=read(kind,HERE.parent/"direct-get-batch")
        need(a["rust_sha256"]==RUST and b["rust_sha256"]==OLD and
             a["oracle_sha256"]==b["oracle_sha256"]==GO and a["harness_sha256"]==b["harness_sha256"] and
             len(a["cases"])==count and a["cases"].keys()==b["cases"].keys(),kind+" exact fixed suite")
        need({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==known,kind+" fixed gaps")
        for k,v in a["cases"].items():
            need("observed" in v["reference"] and v["verdict"]==b["cases"][k]["verdict"],k+" unchanged verdict")
            if k not in known:
                need(v["candidate"]["observed"]==v["reference"]["observed"]==
                     b["cases"][k]["candidate"]["observed"],k+" unchanged projection")
    g=read("guard")
    need(g["rust_sha256"]==RUST and g["reference_sha256"]==GO and g["no_added_or_removed_paths"]
         and not g["raw_interoperability"],"existing raw Go directory guard")
    print("Verified 24 timestamp Direct Get comparisons, 6 prior batch checks and 132/137 unchanged fixed.")

if __name__=="__main__":
    main()
