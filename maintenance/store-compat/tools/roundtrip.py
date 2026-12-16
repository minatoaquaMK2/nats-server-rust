#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Test Go -> Rust neutral snapshot -> reconstructed Go FileStore on synthetic copies."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile

from oracle import HEADER, api, fixture, run, enc, publish, verify_oracle
from compare import eq, fingerprint


def check_info(client, expected, expected_consumers):
    for name,want in expected.items():
        got=api(client,f"STREAM.INFO.{name}",{"deleted_details":True,"subjects_filter":">"})
        eq(got["created"],want["created"],f"{name} creation")
        eq(got["config"],want["config"],f"{name} config")
        eq(got["state"],want["state"],f"{name} stream state after Go restart")
        for seq,expected_msg in want["messages"].items():
            actual_msg=api(client,f"STREAM.MSG.GET.{name}",{"seq":seq})["message"]
            eq(actual_msg,expected_msg,f"{name} stored seq={seq} header/body/timestamp")
    for name,expected in expected_consumers.items():
        got=api(client,f"CONSUMER.INFO.DATA.{name}")
        for field in ["config","created","num_ack_pending","num_redelivered","num_pending"]:
            eq(got[field],expected[field],f"consumer {name} {field}")
        for q in ["delivered","ack_floor"]:
            for k in ["consumer_seq","stream_seq"]:
                eq(got[q][k],expected[q][k],f"consumer {name} {q} {k}")


def check(go, worker, tmp):
    source,expected=fixture(go,tmp/"original")
    source_before=fingerprint(source)
    tree=tmp/"rebuilt"
    tree.mkdir()
    target=tree/"store"/"jetstream"/"$G"/"streams"
    target.mkdir(parents=True)
    for stream in source.iterdir():
        archive=tree/f"{stream.name}.json"
        archive.write_bytes(subprocess.check_output([worker,stream],timeout=20))
        subprocess.run([worker,"--export",archive,target/stream.name],check=True,timeout=20)
        output_before=fingerprint(target/stream.name)
        retry=subprocess.run([worker,"--export",archive,target/stream.name],capture_output=True,timeout=20)
        eq(retry.returncode,1,"refuse existing destination")
        eq(fingerprint(target/stream.name),output_before,"refused export must not overwrite existing copy")
        print(f"RECONSTRUCTED {stream.name} to a new directory; existing-destination refusal passed")
    eq(fingerprint(source),source_before,"original Go storage remains untouched")
    assert not any(target.glob(".nats-store-stage-*"))
    with run(go, directory=tree,config=f'jetstream {{ store_dir: "{tree / "store"}" }}\n') as server, server() as client:
        check_info(client,expected["streams"],expected["consumers"])
        # Go derives a dedup index for retained IDs during recoverMsgs.
        duplicate=json.loads(client.request("event.beta",b"duplicate",header=HEADER).body)
        eq((duplicate.get("duplicate"),duplicate.get("seq")),(True,2),"Go live dedup lookup after reconstruction")
        client.send(b"SUB _INBOX.roundtrip pull\r\nUNSUB pull 1\r\n"+
                    publish("$JS.API.CONSUMER.MSG.NEXT.DATA.reader",enc({"batch":1,"expires":1_000_000_000}),
                            "_INBOX.roundtrip"))
        delivery=client.event()
        eq(delivery.body,b"\x00\x01\xff6","durable pull continues at next retained stream sequence")
        for subject,next_seq in [("event.alpha",9),("nothing",1),("gone",4),("multi.a",15)]:
            ack=json.loads(client.request(subject,b"appended after migration").body)
            eq(ack["seq"],next_seq,f"next assigned sequence {subject}")
    with run(go,directory=tree,config=f'jetstream {{ store_dir: "{tree / "store"}" }}\n') as server, server() as client:
        for stream,last in [("DATA",9),("EMPTY",1),("PURGED",4),("MULTI",15)]:
            state=api(client,f"STREAM.INFO.{stream}")["state"]
            eq(state["last_seq"],last,f"{stream} second Go restart after appending")
    eq(fingerprint(source),source_before,"source remains unchanged after Go target runs")
    print("Go loaded all 4 rebuilt stores, preserved stream and consumer wire state,")
    print("deduplicated a retained ID, advanced the durable pull, appended, and reopened the result.")


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("oracle",type=Path)
    p.add_argument("importer_and_exporter",type=Path)
    a=p.parse_args()
    go=a.oracle.resolve()
    verify_oracle(go)
    with tempfile.TemporaryDirectory() as d:
        check(go,a.importer_and_exporter.resolve(),Path(d))

if __name__=="__main__":
    main()
