#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit persisted portable BackOff results. This does not boot servers."""
import hashlib
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
HERE=Path(__file__).resolve().parent
BASE="e12a4f58634ac1f0588c03aef982a66429cb84da"
SOURCE="1c3ee3e7c7c8682afe8bd5dee69a585b7854afe6"
TREE="c4f1c3380fdb7033d16c4b124dd806025c752b49"
RUST="1a767e0f65a3adc2f440c78fd557084930699420e69235c10c6af693b79fb3fb"
OLD="24d7f0fb57b1311f3892bba3e665fccdc065a53e90e7045cc00270b7414837d3"
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
FIXTURE="tests/snapshot/consumer_backoff_portable.py"
FIXED={"interop.reads_go_durable", "interop.writes_go_durable",
       "interop.reads_go_store", "interop.writes_go_store", "replicas.failover"}
ROUTES={"GG", "GR", "RG", "RR", "RR-native"}
OLD_GAPS={"GR": "10062", "RG": "10063", "RR": "unexpected archive format"}
GATES={"runner-policy", "wire-harness-policy", "cargo-workspace", "wire-core", "wire-cli",
       "wire-jetstream", "baseline", "extended", "go-store-refusal", "archive-portable",
       "archive-pause", "archive-backoff", "archive-backoff-portable", "backoff"}
REPORTS={"go-controls.json", "before.json", "first.json", "merged.json", "portable.json",
         "fixture-calibration.json",
         "native.json", "backoff.json", "baseline.json", "extended.json", "guard.json"}
SOURCES={FIXTURE, "verification/check.py", "tests/snapshot/consumer_backoff.py",
         "tests/snapshot/consumer_backoff_archive.py", "tests/snapshot/public_api.py",
         "tests/snapshot/recovered_pause.py", "crates/nats-rust-jetstream/src/consumer.rs",
         "crates/nats-rust-jetstream/src/consumer/archive_tests.rs", "Cargo.toml", "Cargo.lock"}


def need(condition, message):
    if not condition:
        raise SystemExit("FAIL: "+message)


def read(path, folder=HERE):
    return json.loads((folder/path).read_bytes())


def hashfile(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    manifest=read("manifest.json")
    need((manifest["base"],manifest["source"],manifest["tree"],manifest["go_sha256"],
          manifest["rust_sha256"],manifest["older_rust_sha256"])==(BASE,SOURCE,TREE,GO,RUST,OLD),
         "checkpoint identities")
    need(set(manifest["reports"])==REPORTS and set(manifest["sources"])==SOURCES,"artifact inventory")
    for name,digest in manifest["reports"].items():
        need(hashfile(HERE/name)==digest,name+" report SHA")
    for name,digest in manifest["sources"].items():
        need(hashfile(ROOT/name)==digest,name+" source SHA")

    for name,binary,rounds,topologies in (("go-controls.json",None,3,{"GG"}),
            ("before.json",OLD,1,ROUTES),("first.json",RUST,1,ROUTES),("portable.json",RUST,2,ROUTES)):
        report=read(name)
        need(report["go_sha256"]==GO and report["rust_sha256"]==binary,name+" server digests")
        need(report["tools"]=={"fixture_sha256":hashfile(ROOT/FIXTURE),
                              "helper_sha256":hashfile(ROOT/"tests/snapshot/public_api.py"),
                              "ordinary_sha256":hashfile(ROOT/"tests/snapshot/consumer_backoff.py"),
                              "nats_py":"2.17.0"},name+" executable test identity")
        keys={(r["round"],r["topology"]) for r in report["rows"]}
        need(keys=={(time,k) for time in range(1,rounds+1) for k in topologies}
             and len(keys)==len(report["rows"]),name+" complete topologies")
        for row in report["rows"]:
            topology=row["topology"]
            if binary==OLD and topology in OLD_GAPS:
                need(row["status"]=="ERROR" and OLD_GAPS[topology] in row.get("error",""),topology+" pre-change failure")
                continue
            need(row["status"]=="PASS" and "error" not in row,topology+" passed")
            row=row["observed"]
            timing=row["timing"]
            need(row["archive"]==("native-v1" if topology=="RR-native" else "go-framed")
                 and row["terminal_ack_then_sigkill"] is True and row["chunks"]>=2
                 and row["schedule_ns"]==[230_000_000,6_600_000_000,1_150_000_000]
                 and row["max_deliver"]==5 and row["before_ack_floor"]==1
                 and row["restored_attempts"]==[3,4] and row["confirmed_ack_floor"]==2
                 and (5550 if topology in ("GG","RG") else 6510)<=timing["since_original_ms"]<=7280
                 and 0<=timing["since_terminal_ms"]<=5350
                 and 1104<=timing["tail_ms"]<=1650,topology+" retry/ACK witness")

    for name,count,gaps in (("baseline.json",83,FIXED),("extended.json",54,set())):
        now,old=read(name),read(name,HERE.parent/"direct-get-multilast")
        need((now["rust_sha256"],old["rust_sha256"],now["oracle_sha256"],old["oracle_sha256"])==(RUST,OLD,GO,GO)
             and now["harness_sha256"]==old["harness_sha256"]
             and now["cases"].keys()==old["cases"].keys() and len(now["cases"])==count,name+" fixed cases")
        need({k for k,v in now["cases"].items() if v["verdict"]!="MATCH"}==gaps,name+" five known gaps only")
        for case,row in now["cases"].items():
            need(row["verdict"]==old["cases"][case]["verdict"] and "observed" in row["reference"],case+" verdict")
            if case not in gaps:
                need(row["candidate"]["observed"]==row["reference"]["observed"]==
                     old["cases"][case]["candidate"]["observed"],case+" same projection")
    guard=read("guard.json")
    need(guard["rust_sha256"]==RUST and guard["reference_sha256"]==GO and guard["no_added_or_removed_paths"]
         and guard["raw_interoperability"] is False,"explicit unchanged raw-store refusal")
    earlier=read("fixture-calibration.json")
    need(earlier["source_commit"]=="f7103607619758eaeee9829dfd6957bb091ab7cd" and
         earlier["candidate"]["sha256"]==RUST and earlier["exit"]==1 and
         {k for k,v in earlier["checks"].items() if v["status"]=="FAIL"}=={"cargo-workspace"}
         and earlier["checks"]["archive-backoff-portable"]["status"]=="PASS","retained test-only calibration")
    m=read("merged.json")
    checks={k:v for k,v in m["checks"].items() if v["status"]!="SKIPPED"}
    need(m["source_commit"]==SOURCE and m["tracked_dirty"] is False and m["candidate"]["sha256"]==RUST
         and m["oracle"]["sha256"]==GO and m["runner_sha256"]==hashfile(ROOT/"verification/check.py")
         and m["exit"]==0 and m["status"]=="PASS_WITH_EXPECTED_GAPS" and checks.keys()==GATES
         and all(v["status"]==("EXPECTED_GAP" if k=="baseline" else "PASS") for k,v in checks.items())
         and len(checks["archive-backoff-portable"]["cases"])==10,"full combined regression gate")
    test_results=checks["cargo-workspace"]["test_result_lines"]
    need(any("35 passed; 0 failed" in row for row in test_results) and
         any("14 passed; 0 failed" in row for row in test_results),"JetStream crate test counts")
    for name, shape in (("native.json",2),("backoff.json",12)):
        q=read(name)
        need(q["rust_sha256"]==RUST and len(q["rows"])==shape and
             all(r["status"]==("PASS" if name=="native.json" else "MATCH") for r in q["rows"]),name+" adjacent cases")
    print("Verified 15 portable BackOff archive operations, 14 adjacent client operations and 132/137 unchanged fixed projections.")


if __name__=="__main__":
    main()
