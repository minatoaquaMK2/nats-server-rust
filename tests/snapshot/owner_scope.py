#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Regression gates for ordinary Core fanout and broker-bound backup sessions."""
from __future__ import annotations
import argparse
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "parity"))
from js_cases import ARGS, api, create, put
from wire import Message, check, enc, publish, run, same

TARGET = "_INBOX.stage"
REPLY = "_INBOX.reply"
ORACLE = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
UNRELATED = ["$JS.SNAPSHOT.app", "$JS.SNAPSHOT.ACK.UNKNOWN", "$JS.SNAPSHOT.RESTORE.UNKNOWN"]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def control(exe, enabled):
    with run(exe, args=ARGS if enabled else []) as launch:
        sender = launch()
        same(sender.flush(b"SUB $JS.SNAPSHOT.> consumer\r\n"), [])
        payload = b"ordinary\x00core"
        for subject in UNRELATED:
            actual = sender.flush(publish(subject, payload))
            same(actual, [Message(subject, "consumer", body=payload)], subject)


def lifecycle(exe, cache):
    cfg = "disable_sublist_cache: " + str(not cache).lower() + "\n"
    with run(exe, args=ARGS, config=cfg) as launch:
        owner = launch(no_responders=True)
        peer = launch()
        create(owner, storage="file")
        put(owner, 1, b"A" * 2048)
        same(owner.flush(f"SUB {TARGET} data\r\nSUB {REPLY} meta\r\n".encode()), [])
        same(peer.flush(f"SUB {TARGET} peer\r\nSUB {REPLY} duplicate\r\n".encode()), [])

        def ordinary(stage):
            same(owner.flush(publish(TARGET, stage)), [Message(TARGET, "data", body=stage)])
            same(peer.flush(), [Message(TARGET, "peer", body=stage)])

        # The inbox remains continuously subscribed throughout normal delivery,
        # targeted transfer, and ordinary delivery again, exercising cache hits.
        ordinary(b"before")
        req = {"deliver_subject": TARGET, "chunk_size": 1024,
               "window_size": 1024, "archive_format": "native-v1"}
        owner.send(publish("$JS.API.STREAM.SNAPSHOT.CASE", enc(req), REPLY))
        meta = owner.event()
        same((meta.subject, meta.sid), (REPLY, "meta"))
        metadata = json.loads(meta.body)
        same(metadata["state"]["messages"], 1)
        image = bytearray()
        for _ in range(64):
            data = owner.event()
            same((data.subject, data.sid), (TARGET, "data"))
            if not data.body:
                check(data.header.startswith(b"NATS/1.0 204"), "missing end of transfer")
                break
            image.extend(data.body)
            check(data.reply.startswith("$JS.SNAPSHOT.ACK."), "missing chunk reply subject")
            owner.send(publish(data.reply))
        else:
            raise AssertionError("transfer did not finish")
        check(image.startswith(b"NRJSNP01") and len(image) > 2048, "unexpected archive")
        same(peer.flush(), [], "recipient scope for metadata and data")
        ordinary(b"after")

    with run(exe, args=ARGS, config=cfg) as launch:
        receiver = launch(no_responders=True)
        settings = {"config": metadata["config"], "state": metadata["state"]}

        def begin():
            return api(receiver, "STREAM.RESTORE.CASE", "stream_restore", settings)["deliver_subject"]

        initial = begin()
        same(receiver.request(initial, image[:256]).body, b"")
        receiver.connect(no_responders=True)
        replacement = begin()
        check(replacement != initial, "new control subject required")
        old = receiver.request(initial, image[:256])
        check(old.header.startswith(b"NATS/1.0 503"), "re-CONNECT must cancel previous upload")
        same(receiver.request(replacement, image).body, b"")
        final = json.loads(receiver.request(replacement).body)
        same(final["state"]["messages"], 1, "new owner installation")
        same(api(receiver, "STREAM.INFO.CASE", "stream_info")["state"]["messages"], 1)

    return {"cache_enabled": cache, "same_inbox_ordinary_before_after": True,
            "same_account_transfer_target_only": True, "reconnect_cancels_upload": True,
            "new_owner_installs_after_cancellation": True}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("rust", type=Path)
    p.add_argument("go", type=Path)
    p.add_argument("--report", type=Path)
    p.add_argument("--repeat", type=int, default=1)
    args = p.parse_args()
    rust = args.rust.resolve(strict=True)
    go = args.go.resolve(strict=True)
    check(args.repeat > 0, "positive repeat count required")
    sha = digest(rust)
    same(digest(go), ORACLE, "pinned Go oracle")
    rows = []
    for _ in range(args.repeat):
        for exe in (go, rust):
            for enabled in (False, True):
                control(exe, enabled)
        rows.append([lifecycle(rust, enabled) for enabled in (True, False)])
        print("PASS unrelated Core fanout, cached and uncached target filtering, accepted re-CONNECT")
    same(digest(rust), sha)
    same(digest(go), ORACLE)
    if args.report:
        with args.report.open("x") as out:
            json.dump(dict(go_sha256=ORACLE, rust_sha256=sha, script_sha256=digest(Path(__file__)),
                           ordinary_subjects_checked_with_and_without_js=UNRELATED,
                           rust_specific_lifecycle=rows), out, indent=2)
            out.write("\n")


if __name__ == "__main__":
    main()
