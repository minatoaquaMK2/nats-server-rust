#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Audit the post-reset JetStream negotiation receipt without a server."""
from collections import Counter
import hashlib,json
from pathlib import Path
HOME=Path(__file__).resolve().parent
ROOT=HOME.parent.parent
GO="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
OLD="f09052513e372ca9325440795172c1454ebbf8d49688737c433744f7bea40dd6"
SOURCE="64cf76f33ce64eddbed901a6dfa3d8597429fe09"
GROUPS={"level.read_headers","level.management_reads","level.direct_get","level.read_precedence"}
GAPS={"interop.reads_go_store","interop.writes_go_store","interop.reads_go_durable",
      "interop.writes_go_durable","replicas.failover"}


def need(condition,name):
    if not condition:
        raise SystemExit("FAIL: "+name)


def read(name):
    return json.loads((HOME/(name+".json")).read_bytes())


def sha(f):
    need(f.resolve().is_relative_to(ROOT),"invalid path")
    with f.open("rb") as stream:
        return hashlib.file_digest(stream,"sha256").hexdigest()


def main():
    get=read("results")
    got=get["rust_sha256"]
    need(get["source"]==SOURCE and get["previous_rust_sha256"]==OLD and get["go_sha256"]==GO,
         "source and executable mapping")
    need(len(got)==64 and got not in (GO,OLD) and get["fresh_run"]
         and not get["full_parity"] and not get["accepted_formal_proof"],"bounded claim")
    need(set(get["reports"])=={"level-1.json","level-2.json","level-3.json","before.json",
        "client.json","client-before.json","baseline.json","extended.json","guard.json"},"reports")
    for f,d in get["reports"].items():
        need(sha(HOME/f)==d,f)
    want={"Cargo.toml","Cargo.lock","parity/recovered_level_reads.py","tests/snapshot/recovered_level_client.py",
          "tests/snapshot/recovered_pause.py","tests/snapshot/public_api.py"}
    for pattern in ("src/**/*.rs","crates/*/src/**/*.rs","crates/*/Cargo.toml"):
        want.update(str(f.relative_to(ROOT)) for f in ROOT.glob(pattern))
    need(want<=get["sources"].keys(),"source inventory")
    for f,d in get["sources"].items():
        need(sha(ROOT/f)==d,f)
    source=ROOT/"parity"
    paths=[source/f for f in ("fetch_oracle.py","parity.py","wire.py")]
    paths+=sorted(source.glob("*_cases.py"))
    h=hashlib.sha256()
    for f in paths:
        h.update(f.name.encode()+b"\0"+f.read_bytes()+b"\0")
    harness=h.hexdigest()
    ref={}
    for n in ("before","level-1","level-2","level-3"):
        d=read(n)
        current=OLD if n=="before" else got
        need((d["oracle_sha256"],d["rust_sha256"],d["harness_sha256"])==(GO,current,harness),n)
        need(d["level_probe_sha256"]==get["sources"]["parity/recovered_level_reads.py"],n+" script")
        need(set(d["cases"])==GROUPS,n+" cases")
        need(d["counts"]==({"CANDIDATE_ERROR":4} if n=="before" else {"MATCH":4}),n+" counts")
        for k,row in d["cases"].items():
            need("error" not in row["reference"],k+" upstream control")
            obs=row["reference"]["observed"]
            need(ref.setdefault(k,obs)==obs,k+" repeated control")
            if n=="before":
                need(row["verdict"]=="CANDIDATE_ERROR" and "error" in row["candidate"],k+" prior")
            else:
                need(row["verdict"]=="MATCH" and row["candidate"]["observed"]==obs,k+" response")
    need(len(ref["level.read_headers"])==19 and len(ref["level.management_reads"])==8
         and ref["level.direct_get"]["direct_get"]==412 and
         ref["level.direct_get"]["last_by_subject"]==412,"read coverage")
    prior=read("client-before"); new=read("client")
    for d,exe in ((prior,OLD),(new,got)):
        root=get["sources"]
        need((d["rust_sha256"],d["go_sha256"],d["client"])==(exe,GO,"nats-py 2.17.0"),"client executable")
        need(d["script_sha256"]==root["tests/snapshot/recovered_level_client.py"] and
             d["helper_sha256"]==root["tests/snapshot/public_api.py"] and
             d["runner_sha256"]==root["tests/snapshot/recovered_pause.py"],"client sources")
        need(len(d["rows"])==1,"one client round trip")
    a,b=prior["rows"][0],new["rows"][0]
    need(a["status"]=="CANDIDATE_ERROR" and b["status"]=="MATCH"
         and a["oracle"]==b["oracle"]==b["candidate"] and b["oracle"]["ack_floor"]==1,
         "actual client round trip")
    for name,total,nongreen in (("baseline",83,GAPS),("extended",54,set())):
        d=read(name)
        need((d["rust_sha256"],d["oracle_sha256"],d["harness_sha256"])==(got,GO,harness),"fixed identity")
        cases=d["cases"]
        need(len(cases)==total and {k for k,v in cases.items() if v["verdict"]!="MATCH"}==nongreen,
             name+" fixed observations")
        need(all("observed" in v["reference"] and "error" not in v["reference"] and
                 (v["verdict"]=="CANDIDATE_ERROR" if k in nongreen else
                  v["reference"]["observed"]==v["candidate"]["observed"]) for k,v in cases.items()),name)
    guard=read("guard")
    need(guard["rust_sha256"]==got and guard["reference_sha256"]==GO
         and guard["no_added_or_removed_paths"] and not guard["raw_interoperability"],"refusal guard")
    need(get["isolated_jetstream"]=={"passed":30,"failed":0,"ignored":0},"crate tests")
    print("Offline audit: four read-only groups × three rounds; one nats-py loopback round trip. Fixed 132/137.")


if __name__=="__main__":
    main()
