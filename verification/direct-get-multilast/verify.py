#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit the bounded, read-only Direct Get MultiLast parity increment."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
SOURCE="24ab15f303fbb272be22a5dc93b6df1157cab353"
TREE="23ead3998e8f5ac67cd65076bbcff9e0222a86e9"
BASE="1a605335c5a032100d8d591222717a9f0c1a434c"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD="60467a6e505cbf5d41db471a9659d2803b1eb951d3a88cfa54d86210c78ea0bf"
RUST="24d7f0fb57b1311f3892bba3e665fccdc065a53e90e7045cc00270b7414837d3"
FIXTURE="tests/snapshot/direct_get_multilast.py"
SEQ="tests/snapshot/direct_get_batch.py"
TIME="tests/snapshot/direct_get_start_time.py"
API="tests/snapshot/public_api.py"
PATTERNS=("Cargo.toml","Cargo.lock","src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml",
          FIXTURE,SEQ,TIME,API,"tests/snapshot/recovered_pause.py","parity/*.py")
KNOWN={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
       "interop.writes_go_durable","replicas.failover"}

TOPICS=("events.keep.a","events.other","events.keep.b","events.keep.a","events.other",
        "events.keep.deep.path","events.keep.c","events.keep.a","events.keep.a","events.keep.c","events.other")


def page(seq, pending, ceiling, subjects=TOPICS):
    prev=0
    left=pending+len(seq)
    rows=[]
    for n in seq:
        left-=1
        rows.append({"sequence":n,"subject":subjects[n-1],"pending":left,"previous":prev,"same_timestamp":True})
        prev=n
    return {"records":rows,"terminal":{"Status":"204","Description":"EOB","Nats-Num-Pending":str(pending),
                                      "Nats-Last-Sequence":str(prev),"Nats-UpTo-Sequence":str(ceiling)}}


def status(n,reason):
    return {"records":[],"terminal":{"Status":str(n),"Description":reason}}


BAD=status(408,"Bad Request")
EMPTY=status(404,"No Results")
CASES={
    "overlap_latest":{"latest":page([3,5,7,8],0,8),"order_independent":True},
    "pinned_sequence_resume":{"first":page([3,5],2,8),"pinned_continuation":page([7,8],0,8),
                              "cursor_after_pinned":page([],0,8),"new_snapshot":page([9,10,11],0,11)},
    "upper_ceiling":{"inclusive_seq":page([2,3,4],0,4),"exclusive_at_stored_time":page([2,3,4],0,4),
                     "one_ns_later":page([3,4,5],0,5),"at_first_time":EMPTY,
                     "ceiling_past_head":page([3,5,7,8],0,30)},
    "soft_byte_limit":{"stored_cost":297,"one_byte":page([3],2,8),"exact":page([3],2,8),
                       "one_more":page([3,7],1,8)},
    "empty_and_validation":{"empty":EMPTY,"unmatched":EMPTY,"conflicted_bounds":BAD},
    "file_restart":{"reopened":page([3,5,6,7,8],0,8),"unchanged_consumer":True},
    "ordinary_result_cap":{"over_scope":status(413,"Too Many Results"),
                           "at_1024_with_batch_one":page([1],1023,1024,("events.catalog.key1",)),
                           "unchanged_catalog":True},
}


def need(o,msg):
    if not o:
        raise SystemExit("FAIL: "+msg)


def read(name,folder=HERE):
    return json.loads((folder/(name+".json")).read_bytes())


def h(p):
    need(p.resolve().is_relative_to(ROOT),"path outside source archive")
    return hashlib.sha256(p.read_bytes()).hexdigest()


def main():
    m=read("results")
    need((m["source"],m["source_tree"],m["base"],m["rust_sha256"],m["prior_rust_sha256"],m["go_sha256"])
         ==(SOURCE,TREE,BASE,RUST,OLD,GO),"exact source and binary identities")
    need(m["engine"]=={"passed":47,"failed":0,"ignored":0} and not m["full_parity"] and
         not m["accepted_anneal"],"crate results and proof scope")
    files={"go","old","scored","batch-regression","time-regression","baseline","extended","guard"}
    need(set(m["reports"])=={f+".json" for f in files},"report inventory")
    need(set(m["sources"])=={str(f.relative_to(ROOT)) for p in PATTERNS for f in ROOT.glob(p)},"source inventory")
    for k,v in m["reports"].items():
        need(h(HERE/k)==v,k+" exact report")
    for k,v in m["sources"].items():
        need(h(ROOT/k)==v,k+" exact source")
    for name,count,binary,verdict in (("go",2,None,"ORACLE_OK"),("old",1,OLD,"DIFFERENT"),("scored",4,RUST,"MATCH")):
        q=read(name)
        need((q["go_sha256"],q["rust_sha256"],q["nats_py"])==(GO,binary,"2.17.0") and
             q["fixture_sha256"]==m["sources"][FIXTURE] and q["batch_helper_sha256"]==m["sources"][SEQ] and
             q["time_helper_sha256"]==m["sources"][TIME] and q["helper_sha256"]==m["sources"][API],
             name+" exact inputs")
        need(len(q["rows"])==count*len(CASES) and
             {(r["round"],r["case"]) for r in q["rows"]}=={(i,k) for i in range(1,count+1) for k in CASES},
             name+" complete cases")
        for r in q["rows"]:
            k=r["case"]; expected=CASES[k]
            need(r["status"]==verdict and r["go"]==expected and "go_error" not in r,k+" pinned reference")
            if binary==RUST:
                need(r["rust"]==expected and "rust_error" not in r,k+" matched")
            elif binary==OLD:
                old={x:BAD if isinstance(v,dict) else v for x,v in expected.items()}
                need(r["rust"]==old,k+" previous unsupported mode")
    for name,helper,old_file in (("batch-regression",SEQ,"batch-regression"),("time-regression",TIME,"scored")):
        q=read(name); p=read(old_file,HERE.parent/"direct-get-start-time")
        x={r["case"]:r["go"] for r in p["rows"] if r["round"]==1}
        need(q["go_sha256"]==GO and q["rust_sha256"]==RUST and q["nats_py"]=="2.17.0" and
             q["fixture_sha256"]==m["sources"][helper] and len(q["rows"])==6 and
             {r["case"] for r in q["rows"]}==set(x),name+" exact regressions")
        for r in q["rows"]:
            need(r["status"]=="MATCH" and r["go"]==r["rust"]==x[r["case"]],r["case"]+" unchanged data")
    for panel,n,gaps in (("baseline",83,KNOWN),("extended",54,set())):
        q=read(panel); p=read(panel,HERE.parent/"direct-get-start-time")
        need(q["rust_sha256"]==RUST and p["rust_sha256"]==OLD and q["oracle_sha256"]==p["oracle_sha256"]==GO and
             q["harness_sha256"]==p["harness_sha256"] and len(q["cases"])==n and
             q["cases"].keys()==p["cases"].keys(),panel+" exact reference")
        need({k for k,v in q["cases"].items() if v["verdict"]!="MATCH"}==gaps,panel+" remaining gaps")
        for k,v in q["cases"].items():
            need("observed" in v["reference"] and v["verdict"]==p["cases"][k]["verdict"],k+" unchanged verdict")
            if k not in gaps:
                need(v["candidate"]["observed"]==v["reference"]["observed"]==
                     p["cases"][k]["candidate"]["observed"],k+" unchanged projection")
    g=read("guard")
    need(g["rust_sha256"]==RUST and g["reference_sha256"]==GO and g["no_added_or_removed_paths"]
         and not g["raw_interoperability"],"retained explicit Go storage guard")
    print("Verified 28 MultiLast comparisons, 12 adjacent Direct Get checks and 132/137 unchanged fixed projections.")


if __name__=="__main__":
    main()
