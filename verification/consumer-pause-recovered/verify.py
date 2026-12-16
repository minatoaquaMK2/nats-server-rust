#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline integrity and outcome audit of the *reconstructed* PAUSE candidate."""
from collections import Counter
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
RUST = "f09052513e372ca9325440795172c1454ebbf8d49688737c433744f7bea40dd6"
GO = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
CODE = "fa577b0340bcbf7f4173591871b7b2b3261ba354"
BASE = "df9a22ea957be8b1ce894bf74e6c4ad76015bc9f"
GAPS = {"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
        "interop.writes_go_durable","replicas.failover"}
PAUSE = {"manual","timer","push_heartbeat","pull_status","ordinary_update",
         "cancelled_pull","ack_redelivery","sigkill_restart"}
TRANSFER = {"GG","GR","RG","RR","RR-native"}


def need(ok, label):
    if not ok:
        raise SystemExit("FAIL: " + label)


def checksum(path):
    need(path.resolve().is_relative_to(ROOT), "unsafe manifest path")
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()


def read(name):
    return json.loads((HERE/(name+".json")).read_bytes())


def hash_harness():
    p=ROOT/"parity"
    f=[p/n for n in ("fetch_oracle.py","parity.py","wire.py")]
    f.extend(sorted(p.glob("*_cases.py")))
    h=hashlib.sha256()
    for x in f:
        h.update(x.name.encode()+b"\0"+x.read_bytes()+b"\0")
    return h.hexdigest()


def verify():
    record=read("results")
    need((record["product_source"],record["reconstructed_from"],record["rust_sha256"],
          record["reference_sha256"])==(CODE,BASE,RUST,GO),"source/executable identity")
    need(record["fresh_reconstruction"] and not record["accepted_formal_proof"]
         and not record["full_compatibility"],"unsupported claim")
    for group,base in (("sources",ROOT),("reports",HERE)):
        for f,h in record[group].items():
            need(checksum(base/f)==h,f)
    need(set(record["reports"])=={"pause.json","archive.json","baseline.json","extended.json","guard.json",
                                  "known-first-oracle.json","timer-corrected-go.json"},"report inventory")
    wanted={"Cargo.lock","Cargo.toml","tests/snapshot/public_api.py","tests/snapshot/recovered_pause.py",
            "tests/snapshot/recovered_pause_archive.py"}
    for pattern in ("src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml","parity/*_cases.py"):
        wanted.update(str(f.relative_to(ROOT)) for f in ROOT.glob(pattern))
    need(wanted<=record["sources"].keys(),"runtime binding")
    need(record["workspace"] == {"passed":133,"failed":0,"ignored":10} and
         record["mixed"] == {"passed":10,"failed":0,"ignored":0} and
         record["isolated_jetstream"] == {"passed":27,"failed":0,"ignored":0},"test totals")
    p=read("pause"); t=read("archive"); pkg="tests/snapshot/"
    for report in (p,t):
        need((report["go_sha256"],report["rust_sha256"])==(GO,RUST),"fresh wire test identity")
    need(p["source_sha256"]==record["sources"][pkg+"recovered_pause.py"] and
         p["helper_sha256"]==record["sources"][pkg+"public_api.py"] and
         p["nats_py"]=="2.17.0","pause fixture")
    rp=p["rows"]
    need(len(rp)==24 and {(r["round"],r["case"]) for r in rp}==
         {(n,k) for n in (1,2,3) for k in PAUSE},"pause scenarios")
    expected={}
    for row in rp:
        need(row["status"]=="MATCH" and row["go"]==row["rust"],row["case"])
        need(expected.setdefault(row["case"],row["go"])==row["go"],"repeat "+row["case"])
    need(t["tools"]=={"fixture_sha256":record["sources"][pkg+"recovered_pause_archive.py"],
                      "helper_sha256":p["helper_sha256"],"pause_sha256":p["source_sha256"],
                      "nats_py":"2.17.0"},"archive fixture")
    rt=t["rows"]
    need(len(rt)==15 and {(r["round"],r["topology"]) for r in rt}==
         {(n,k) for n in (1,2,3) for k in TRANSFER},"archive variants")
    for row in rt:
        topology=row["topology"]
        need(row["status"]=="PASS" and row["observed"]=={
             "absolute_deadline_retained":True,"paused_after_sigkill":True,"initial_pending":2,
             "after_resume":1,"ack_floor":1,
             "format":"native-v1" if topology=="RR-native" else "go-framed"},topology)
    g=read("known-first-oracle")
    need(g["go_sha256"]==GO and g["rust_sha256"] is None and
         Counter(row["status"] for row in g["rows"])=={"ORACLE_OK":7,"ORACLE_ERROR":1},
         "first fixture run must remain separate and non-green")
    need({row["case"] for row in g["rows"] if row["status"]=="ORACLE_ERROR"}=={"pull_status"},
         "first unscored control")
    retry=read("timer-corrected-go")
    need(retry["go_sha256"]==GO and retry["rust_sha256"] is None and
         len(retry["rows"])==3 and all(row["case"]=="timer" and row["status"]=="ORACLE_OK"
                                      for row in retry["rows"]),"timer calibration")
    h=hash_harness()
    for panel,total,nongreen in (("baseline",83,GAPS),("extended",54,set())):
        data=read(panel); observed=data["cases"]
        need((data["oracle_sha256"],data["rust_sha256"],data["harness_sha256"])==(GO,RUST,h),
             panel+" pinned inputs")
        need(len(observed)==total and {k for k,v in observed.items() if v["verdict"]!="MATCH"}==nongreen,
             panel+" inventory")
        for k,v in observed.items():
            need("observed" in v["reference"] and "error" not in v["reference"],panel+" control "+k)
            if k in nongreen:
                need(v["verdict"]=="CANDIDATE_ERROR",k)
            else:
                need(v["candidate"]["observed"]==v["reference"]["observed"],k)
    guard=read("guard")
    need(guard["rust_sha256"]==RUST and guard["reference_sha256"]==GO and
         not guard["raw_interoperability"] and guard["no_added_or_removed_paths"] and
         guard["unchanged_file_contents"]>0 and guard["exit"]!=0,"raw-store refusal")
    print("Offline audit passed: 24 PAUSE results, 15 archive results; fixed comparison remains 132/137.")
    print("No accepted formal proof. This is not the pre-reset executable or its receipts.")


if __name__=="__main__":
    verify()
