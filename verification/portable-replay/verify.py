#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit saved ReplayOriginal transfer evidence; does not start any server."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
BASE="7e5254f985d10791c339b7d73a412aa74d3a485c"
SOURCE="bc29e1c60024d231bc0f03c8f495f68324ebe57b"
TREE="6acdabda4a864c4f865d7bf588d18f5ef69d1b35"
RUST="67ad5530b931fe2095bc879998a01a39d7c83152c163405d52c53cbd29b2b73c"
OLD="1a767e0f65a3adc2f440c78fd557084930699420e69235c10c6af693b79fb3fb"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
FIXTURE="tests/snapshot/replay_original_portable.py"
ROUTES={"GG", "GR", "RG", "RR", "RR-native"}
OLD_GAPS={"GR":"10062","RG":"10063","RR":"unexpected archive format"}
KNOWN={"interop.reads_go_durable","interop.writes_go_durable","interop.reads_go_store",
       "interop.writes_go_store","replicas.failover"}
GATES={"runner-policy","wire-harness-policy","cargo-workspace","wire-core","wire-cli","wire-jetstream",
       "baseline","extended","go-store-refusal","replay-original","replay-precision","archive-portable",
       "archive-backoff-portable","archive-replay","archive-replay-portable","archive-replay-running"}
REPORTS={"go-restart.json","go-running.json","before.json","first.json","portable.json","running.json",
         "native.json","ordinary.json","precision.json","backoff-portable.json","baseline.json",
         "extended.json","guard.json","merged.json"}
SOURCES={FIXTURE,"verification/check.py","tests/snapshot/replay_original.py",
         "tests/snapshot/replay_original_archive.py","tests/snapshot/replay_original_precision.py",
         "tests/snapshot/public_api.py","tests/snapshot/recovered_pause.py","tests/snapshot/consumer_backoff_portable.py",
         "crates/nats-rust-jetstream/src/consumer.rs","crates/nats-rust-jetstream/src/consumer/replay.rs",
         "crates/nats-rust-jetstream/src/consumer/archive_tests.rs","Cargo.toml","Cargo.lock"}


def need(condition,message):
    if not condition:
        raise SystemExit("FAIL: "+message)


def hashfile(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(name,root=HERE):
    return json.loads((root/name).read_bytes())


def rows(name,binary,rounds,topologies,restart):
    doc=read(name)
    need(doc["go_sha256"]==GO and doc["rust_sha256"]==binary,name+" immutable executable inputs")
    need(doc["tools"]=={"fixture_sha256":hashfile(ROOT/FIXTURE),
                        "helper_sha256":hashfile(ROOT/"tests/snapshot/public_api.py"),
                        "replay_sha256":hashfile(ROOT/"tests/snapshot/replay_original.py"),
                        "nats_py":"2.17.0"},name+" exact client and fixture")
    keys={(row["round"],row["topology"]) for row in doc["rows"]}
    need(len(keys)==len(doc["rows"]) and keys=={(i,k) for i in range(1,rounds+1) for k in topologies},
         name+" exact topology entries")
    for row in doc["rows"]:
        k=row["topology"]
        if binary==OLD and k in OLD_GAPS:
            need(row["status"]=="ERROR" and OLD_GAPS[k] in row.get("error",""),k+" original gap")
            continue
        need(row["status"]=="PASS" and "error" not in row,k+" successful transfer")
        o=row["observed"]
        need(o["archive"]==("native-v1" if k=="RR-native" else "go-framed")
             and o["terminal_restore_ack"] is True and o["sigkill_after_ack"] is restart
             and o["chunks"]>=2 and o["delivered_before_restore"]==2 and o["retained_ack_floor"]==1
             and o["retained_ack_pending"]==1 and o["restored_first_unread"]==[3,4]
             and o["source_live_record_became_archived_history"] is True
             and o["no_wait_before_tail"]==404 and o["immediate_live"]==[5,6],k+" exact protocol witness")
        historical,live=o["timing"]["restored"],o["timing"]["live"]
        need(len(historical["actual_ms"])==len(live["actual_ms"])==2 and
             len(historical["source_ms"])==len(live["source_ms"])==1,k+" exact timing inventory")
        h=historical["source_ms"][0]
        need(h>=145 and live["source_ms"][0]>=145 and 0<=historical["actual_ms"][0]<=200 and
             h-56<=historical["actual_ms"][1]<=h+201 and
             0<=live["actual_ms"][0]<=200 and 0<=live["actual_ms"][1]<=130,k+" replay paced only archive")


def main():
    m=read("manifest.json")
    need((m["base"],m["source"],m["tree"],m["rust_sha256"],m["older_rust_sha256"],m["go_sha256"])
         ==(BASE,SOURCE,TREE,RUST,OLD,GO),"exact source checkpoints")
    need(set(m["reports"])==REPORTS and set(m["sources"])==SOURCES,"exact file inventory")
    for k,v in m["reports"].items():
        need(hashfile(HERE/k)==v,k+" exact report")
    for k,v in m["sources"].items():
        need(hashfile(ROOT/k)==v,k+" exact source")
    rows("go-restart.json",None,3,{"GG"},True)
    rows("go-running.json",None,2,{"GG"},False)
    rows("before.json",OLD,1,ROUTES,True)
    rows("first.json",RUST,1,ROUTES,True)
    rows("portable.json",RUST,1,ROUTES,True)
    rows("running.json",RUST,1,ROUTES,False)
    for filename,n,gaps in (("baseline.json",83,KNOWN),("extended.json",54,set())):
        a,b=read(filename),read(filename,HERE.parent/"portable-backoff")
        need((a["rust_sha256"],b["rust_sha256"],a["oracle_sha256"],b["oracle_sha256"])==(RUST,OLD,GO,GO)
             and a["harness_sha256"]==b["harness_sha256"] and a["cases"].keys()==b["cases"].keys()
             and len(a["cases"])==n, filename+" pinned reference/harness")
        need({k for k,v in a["cases"].items() if v["verdict"]!="MATCH"}==gaps,filename+" unchanged gaps")
        for name,case in a["cases"].items():
            need(case["verdict"]==b["cases"][name]["verdict"] and "observed" in case["reference"],name+" verdict")
            if name not in gaps:
                need(case["candidate"]["observed"]==case["reference"]["observed"]==
                     b["cases"][name]["candidate"]["observed"],name+" fixed projection")
    ref=read("guard.json")
    need(ref["rust_sha256"]==RUST and ref["reference_sha256"]==GO and ref["no_added_or_removed_paths"]
         and ref["raw_interoperability"] is False,"raw Go store refusal")
    final=read("merged.json")
    gates={k:v for k,v in final["checks"].items() if v["status"]!="SKIPPED"}
    need(final["source_commit"]==SOURCE and final["tracked_dirty"] is False and final["exit"]==0
         and final["status"]=="PASS_WITH_EXPECTED_GAPS" and final["candidate"]["sha256"]==RUST
         and final["oracle"]["sha256"]==GO and final["runner_sha256"]==hashfile(ROOT/"verification/check.py")
         and gates.keys()==GATES and all(v["status"]==("EXPECTED_GAP" if k=="baseline" else "PASS")
                                        for k,v in gates.items()),"complete workspace + scope run")
    test_results=gates["cargo-workspace"]["test_result_lines"]
    need(any("36 passed; 0 failed" in row for row in test_results) and
         any("14 passed; 0 failed" in row for row in test_results),"50 JetStream Cargo checks")
    for k,n in (("archive-replay-portable",5),("archive-replay-running",5),
                ("archive-backoff-portable",5),("replay-original",7),("replay-precision",2),("archive-replay",1)):
        need(len(gates[k]["cases"])==n,k+" case inventory")
    for report,n,status in (("ordinary.json",7,"MATCH"),("precision.json",2,"MATCH"),
                            ("backoff-portable.json",5,"PASS"),("native.json",1,"PASS")):
        q=read(report)
        need(q["rust_sha256"]==RUST and len(q["rows"])==n and all(r["status"]==status for r in q["rows"]),
             report+" live regression witnesses")
    print("Verified 15 ReplayOriginal archive checks, 15 adjacent checks and 132/137 unchanged fixed projections.")


if __name__=="__main__":
    main()
