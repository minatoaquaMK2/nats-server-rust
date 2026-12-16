#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate and validate a synthetic, cleanly stopped Go 2.15.4 JetStream store.

Use only the official pinned executable, our new test directories, and
loopback. Never point this at an existing store.
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from wire import enc, publish, run

HEADER = b"NATS/1.0\r\nX-Tag: verification\r\nNats-Msg-Id: demo-two\r\n\r\n"

def api(c, subject, msg=None):
    r = json.loads(c.request("$JS.API." + subject, enc(msg or {})).body)
    if "error" in r:
        raise RuntimeError(f"Go oracle API {subject}: {r['error']}")
    return r

def pull(client,name):
    client.send(b"SUB _INBOX.pull.test pull\r\nUNSUB pull 1\r\n"+
                publish(f"$JS.API.CONSUMER.MSG.NEXT.DATA.{name}",
                        enc({"batch": 1, "expires": 1_000_000_000}),
                        "_INBOX.pull.test"))
    return client.event()


def fixture(go, path):
    """Returns active API expectations, then stops the server to persist them."""
    path = Path(path)
    path.mkdir(exist_ok=False)
    with run(go, config='jetstream { store_dir: "' + str(path / "store") + '" }\n',
             directory=path) as server, server() as client:
        api(client, "STREAM.CREATE.DATA", {
            "name": "DATA", "subjects": ["event.*"], "storage": "file",
            "num_replicas": 1, "retention": "limits", "max_msgs_per_subject": -1})
        for i in range(1, 9):
            # Vary record framing and binary data; one record has native headers.
            message = b"\0\1\xff" + str(i).encode()
            ack = json.loads(client.request(
                f"event.{'alpha' if i % 2 else 'beta'}", message,
                header=HEADER if i == 2 else b"").body)
            assert ack["seq"] == i, ack
        api(client, "CONSUMER.DURABLE.CREATE.DATA.reader", {"stream_name": "DATA", "config": {
            "durable_name": "reader", "ack_policy": "explicit", "deliver_policy": "all",
            "replay_policy": "instant", "ack_wait": 600_000_000_000}})
        pending_acks={}
        for i in range(1, 4):
            delivery = pull(client, "reader")
            assert delivery.reply.startswith("$JS.ACK."), delivery
            if i == 1:
                client.request(delivery.reply, b"+ACK")
            else:
                pending_acks[i]=delivery.reply
        api(client, "CONSUMER.DURABLE.CREATE.DATA.retry", {"stream_name": "DATA", "config": {
            "durable_name": "retry", "ack_policy": "explicit", "deliver_policy": "all",
            "replay_policy": "instant", "ack_wait": 600_000_000_000}})
        initial = pull(client, "retry")
        assert initial.reply.startswith("$JS.ACK."), initial
        client.flush(publish(initial.reply, b"-NAK"))
        retried = pull(client, "retry")
        assert retried.reply.split(".")[-5:-2] == ["2","1","2"], retried
        # Middle, secure erase and then tail deletion. One consumer ACK is
        # committed and two still pending; do not erase pending records.
        for seq, no_erase in [(4, True), (5, False), (8, True)]:
            assert api(client, "STREAM.MSG.DELETE.DATA", {"seq": seq, "no_erase": no_erase})["success"]
        api(client, "STREAM.CREATE.EMPTY", {
            "name": "EMPTY", "subjects": ["nothing"], "storage": "file", "num_replicas": 1})
        api(client, "STREAM.CREATE.PURGED", {
            "name": "PURGED", "subjects": ["gone"], "storage": "file", "num_replicas": 1})
        for i in range(3):
            assert json.loads(client.request("gone", str(i).encode()).body)["seq"] == i+1
        api(client, "STREAM.PURGE.PURGED")
        api(client, "STREAM.CREATE.MULTI", {
            "name": "MULTI", "subjects": ["multi.*"], "storage": "file",
            "num_replicas": 1, "max_bytes": 100_000})
        for i in range(1, 15):
            p = bytes([i]) * 6000
            assert json.loads(client.request(
                f"multi.{'a' if i%2 else 'b'}",p).body)["seq"]==i
        for i in [1,2,5,8,10,14]:
            assert api(client, "STREAM.MSG.DELETE.MULTI", {"seq":i, "no_erase":i%2!=0})["success"]
        expected = {"streams": {}, "consumers": {}, "pending_ack_subjects": pending_acks}
        for name in ["DATA", "EMPTY", "PURGED", "MULTI"]:
            info = api(client, f"STREAM.INFO.{name}", {"deleted_details": True, "subjects_filter": ">"})
            snapshots = {}
            for seq in {"DATA":[1,2,3,6,7],"MULTI":[3,4,6,7,9,11,12,13]}.get(name,[]):
                msg = api(client, f"STREAM.MSG.GET.{name}", {"seq": seq})["message"]
                snapshots[seq] = msg
            expected["streams"][name] = dict(state=info["state"], created=info["created"],
                                             config=info["config"], messages=snapshots)
        for durable in ["reader","retry"]:
            expected["consumers"][durable] = api(client, f"CONSUMER.INFO.DATA.{durable}")
    return path / "store" / "jetstream" / "$G" / "streams", expected

def verify_oracle(go):
    version=subprocess.check_output([go,"--version"],text=True).strip()
    with go.open("rb") as file:
        digest=hashlib.file_digest(file,"sha256").hexdigest()
    if version!="nats-server: v2.15.4" or digest!="4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c":
        raise RuntimeError("expected pinned official NATS v2.15.4 Linux amd64 executable")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path)
    parser.add_argument("--keep", type=Path, help="new scratch fixture directory (refuses to replace)")
    parser.add_argument("--importer", type=Path)
    args=parser.parse_args()
    go=args.oracle.resolve()
    verify_oracle(go)
    if args.keep:
        stores, known=fixture(go,args.keep.resolve())
        (args.keep/"expected.json").write_text(json.dumps(known,indent=2,sort_keys=True)+"\n")
        for f in sorted(stores.rglob("*")):
            if f.is_file():
                print(f.relative_to(stores), f.stat().st_size)
        return
    with tempfile.TemporaryDirectory() as sandbox:
        stores, known=fixture(go, Path(sandbox)/"fixture")
        for name, value in known["streams"].items():
            print(name, value["state"], len(value["messages"]))
        if args.importer:
            from compare import check_importer
            check_importer(args.importer.resolve(), stores, known, Path(sandbox))

if __name__=="__main__":
    main()
