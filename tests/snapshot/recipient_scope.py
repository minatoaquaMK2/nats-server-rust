#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Standalone transfer lifetime checks. Only disposable local processes and stores."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from owner_scope import ARGS, TARGET, api, check, create, digest, publish, put, run, same

PROFILE = """
accounts {
    A { jetstream: enabled, users: [{user: a, password: aa}] }
    B { jetstream: enabled, users: [{user: b, password: bb}] }
}
"""
A = {"user": "a", "pass": "aa", "no_responders": True}
B = {"user": "b", "pass": "bb", "no_responders": True}


def begin(manager):
    request = dict(deliver_subject=TARGET, chunk_size=1024, window_size=1024,
                   archive_format="native-v1")
    meta = api(manager, "STREAM.SNAPSHOT.CASE", "stream_snapshot", request)
    same(meta["state"]["messages"], 1, "source unchanged")
    return meta


def part(c):
    m = c.event()
    same(m.subject, TARGET, "download destination")
    same(m.sid, "receive", "selected subscription")
    if m.body:
        check(m.reply.startswith("$JS.SNAPSHOT.ACK.CASE."), "missing reply address")
    else:
        check(m.header.startswith(b"NATS/1.0 204"), "expected successful download EOF")
    return m


def recipient(exe, cache):
    cfg = PROFILE + "disable_sublist_cache: " + str(not cache).lower() + "\n"
    with run(exe, args=ARGS, config=cfg) as launch:
        manager = launch(**A)
        receiver = launch(**A)
        later = launch(**A)
        separate_account = launch(**B)
        create(manager, storage="file")
        put(manager, 1, bytes(range(256)) * 6)
        subscribe = f"SUB {TARGET} receive\r\n".encode()
        same(receiver.flush(subscribe), [])
        same(separate_account.flush(subscribe), [])
        # In each of the first two downloads we leave precisely one chunk in flight.
        # A new negotiation on the same destination is rejected while it remains bound.
        begin(manager)
        first = part(receiver)
        check(first.body.startswith(b"NRJSNP01"), "missing native archive")
        receiver.connect(**A)
        same(receiver.flush(subscribe), [])
        begin(manager)
        second = part(receiver)
        same(second.body, first.body, "same immutable stream")
        check(first.reply != second.reply, "expected fresh receiver session")
        manager.connect(**A)
        begin(manager)
        third = part(receiver)
        same(third.body, first.body, "same immutable stream after manager reset")
        check(third.reply != second.reply, "expected fresh manager session")
        # Interest appearing after the manager bound its receiver cannot retarget
        # the remaining download nor cause duplicate chunks on other connections.
        same(later.flush(subscribe), [])
        m = third
        n = 0
        for _ in range(32):
            if not m.body:
                break
            receiver.send(publish(m.reply))
            n += 1
            m = part(receiver)
        check(not m.body and n >= 2, "expected a multi-chunk download")
        same(later.flush(), [], "late exact interest does not receive active transfer")
        same(separate_account.flush(), [], "same subject in different account")
        # Ordinary Core traffic on the same subject must still fan out.
        same(manager.flush(publish(TARGET, b"public")), [])
        for subscriber in (receiver, later):
            events = subscriber.flush()
            same(len(events), 1, "ordinary Core delivery after transfer")
            same(events[0].body, b"public")
        same(separate_account.flush(), [], "ordinary traffic stays in account")
        return dict(cache_enabled=cache, manager_reset=True, receiver_reset=True,
                    fresh_session_each_time=True, late_interest_not_retargeted=True,
                    ordinary_core_fanout_after_end=True, other_account_same_subject_isolated=True,
                    chunks=n)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("rust", type=Path)
    p.add_argument("--repeat", type=int, default=1)
    p.add_argument("--report", type=Path)
    args = p.parse_args()
    binary = args.rust.resolve(strict=True)
    sha = digest(binary)
    check(args.repeat > 0, "expected positive repeat count")
    runs = []
    for _ in range(args.repeat):
        runs.append([recipient(binary, cache) for cache in (True, False)])
        print("PASS delegated receiver and manager re-CONNECT, cache, late interest, account isolation")
    same(digest(binary), sha)
    if args.report:
        with args.report.open("x") as f:
            json.dump(dict(rust_sha256=sha, script_sha256=digest(Path(__file__)), runs=runs), f, indent=2)
            f.write("\n")


if __name__ == "__main__":
    main()
