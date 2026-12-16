#!/usr/bin/env python3
"""Stream snapshot handoff on the public JetStream API, not file copying."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

from fetch_oracle import HERE
from parity import compare, digest
from js_cases import ARGS, PREFIX, acked, api, commit, create, delivery, durable, fetch, get, js, put, state
from wire import Message as M, check, publish, run, same

SOURCE = "_INBOX.fixture.snapshot"
BODY = b"".join(hashlib.sha256(str(i).encode()).digest() for i in range(256))
HEADER = b"NATS/1.0\r\nSource: migration-fixture\r\n\r\n"


def capture(writer):
    with run(writer, args=ARGS) as s:
        manager = s(no_responders=True)
        receiver = s()
        create(manager, storage="file")
        durable(manager)
        put(manager, 1, b"committed")
        put(manager, 2, BODY, "events.b", HEADER)
        m = fetch(manager)
        delivery(m, pending=1, body=b"committed")
        commit(manager, m)
        acked(manager, 1, 1)
        same(receiver.flush(f"SUB {SOURCE} image\r\n".encode()), [])
        data = api(manager, "STREAM.SNAPSHOT.CASE", "stream_snapshot",
                   {"deliver_subject": SOURCE, "chunk_size": 1024, "window_size": 2048, "jsck": True})
        same(data["config"]["name"], "CASE")
        same(data["state"]["messages"], 2)
        check(data["state"]["consumer_count"] == 1, "missing durable in snapshot metadata")
        archive = bytearray()
        acks = 0
        for _ in range(256):
            frame = receiver.event()
            check(isinstance(frame, M) and frame.subject == SOURCE and frame.sid == "image",
                  "snapshot arrived outside subscribed inbox")
            if not frame.body:
                check(not frame.header or frame.header.startswith(b"NATS/1.0 204"),
                      f"snapshot failed: {frame.header!r}")
                break
            check(len(frame.body) <= 1024, "requested chunk size not honored")
            archive.extend(frame.body)
            if frame.reply:
                receiver.send(publish(frame.reply))
                acks += 1
        else:
            raise AssertionError("unexpectedly large test image or missing completion")
        check(acks >= 2 and len(archive) >= len(BODY), "not a multi-window snapshot")
        return {"config": data["config"], "state": data["state"]}, bytes(archive)


def check_image(c):
    same(state(c), dict(messages=2, first_seq=1, last_seq=2, consumer_count=1))
    get(c, {"seq": 1}, 1, "events.a", b"committed")
    get(c, {"seq": 2}, 2, "events.b", BODY, HEADER)
    acked(c, 1, 1)


def handoff(writer, reader):
    # Fresh input from a live server only: no arbitrary archive files accepted.
    settings, payload = capture(writer)
    with tempfile.TemporaryDirectory() as d:
        with js(reader, d) as c:
            setup = api(c, "STREAM.RESTORE.CASE", "stream_restore", settings)
            destination = setup["deliver_subject"]
            check(destination, "restore upload subject")
            for i in range(0, len(payload), 800):
                ack = c.request(destination, payload[i:i + 800])
                check(not ack.body and not ack.header, f"invalid chunk acknowledgment: {ack!r}")
            result = c.request(destination)
            reply = json.loads(result.body)
            same(reply["type"], PREFIX + "stream_create_response", "restore completed")
            check(not reply.get("error"), f"restore failed: {reply.get('error')}")
            check_image(c)
        with js(reader, d) as c:
            check_image(c)
            second = fetch(c)
            delivery(second, seq=2, delivered=2, subject="events.b", body=BODY, header=HEADER)
            commit(c, second)
            acked(c, 2)
            put(c, 3, b"next")
        return {"recovered": 2, "binary_bytes": len(BODY), "restored_ack_floor": 1,
                "resumed_delivery": 2, "new_sequence": 3, "post_restore_restart": True}


def native(exe, oracle):
    return handoff(exe, exe)


def read_go_snapshot(exe, oracle):
    return handoff(oracle, exe)


def write_go_snapshot(exe, oracle):
    return handoff(exe, oracle)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    p.add_argument("--report", type=Path)
    args = p.parse_args()
    output = args.report
    candidate = args.rust.resolve() if args.rust else None
    oracle = args.go.resolve()
    for path in (oracle, candidate):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            p.error(f"executable missing: {path}")
    if output and output.resolve() in (oracle, candidate):
        p.error("report and executables must differ")
    tests = {}
    for fn in (native, read_go_snapshot, write_go_snapshot):
        fn.paired = True
        tests["snapshot." + fn.__name__] = fn
    with tempfile.TemporaryDirectory() as tmp:
        if candidate:
            copy = Path(tmp) / candidate.name
            shutil.copyfile(candidate, copy)
            copy.chmod(0o700)
            candidate = copy
        args.report = Path(tmp) / "snapshot-report.json"
        code = compare(p, args, tests, oracle, candidate)
        data = json.loads(args.report.read_text())
        data["snapshot_check_sha256"] = digest(Path(__file__))
        if output:
            output.write_text(json.dumps(data, indent=2) + "\n")
        raise SystemExit(code)
