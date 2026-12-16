#!/usr/bin/env python3
"""Deterministic valid-operation state-machine tests, separate from the fixed probes.

The model is an independent assertion layer. A model mismatch against Go is
ORACLE_ERROR and blocks the corresponding comparison; no fixture gets skipped.
"""
from __future__ import annotations

import argparse
import collections
import contextlib
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import tempfile
import time
from dataclasses import dataclass

from fetch_oracle import HERE
from js_cases import (api, create, get, js, put, state, commit, consumer_state, delivery,
                      durable, fetch)
from parity import compare, digest
from wire import Message as M, check, enc, publish, run, same

SUBJECTS = ("job", "job.a", "job.b", "job.a.1", "job.a.2", "job.b.1", "job.x.y.z",
            "team", "team.r", "team.r.1", "team.work", "order.文", "news.weather")
PATTERNS = SUBJECTS + ("*", ">", "*.*", "job.>", "job.*", "job.a.>", "job.*.*",
                       "job.*.1", "*.a", "*.r.>", "team.>", "order.*")
QUEUES = ("jobs", "backup")
# (echo, headers) capabilities per connection.
CLIENTS = ((True, True), (False, True), (True, False), (False, False), (True, True))


def matches(pattern, subject):
    tokens = subject.split(".")
    rule = pattern.split(".")
    for i, word in enumerate(rule):
        if i >= len(tokens):
            return False
        if word == ">":
            return True
        if word != "*" and word != tokens[i]:
            return False
    return len(tokens) == len(rule)


def payload(step):
    return (b"", b"\x00", b"\r\n", "你好".encode(), bytes([step & 255, 0, 255]),
            f"item-{step}".encode())[step % 6]


def note(trace, op):
    trace.update(enc(op) + b"\n")
    return op


@dataclass
class Sub:
    owner: int
    pattern: str
    queue: str = ""
    total: int = 0
    limit: int | None = None


def core(exe, seed, steps, trace):
    rng = random.Random(seed)
    stats = collections.Counter()
    subscriptions = {}
    serial = 0
    with run(exe) as clients:
        peers = [clients(echo=e, headers=h) for e, h in CLIENTS]

        def subscribe(owner, pattern, queue=""):
            nonlocal serial
            serial += 1
            sid = str(serial)
            row = Sub(owner, pattern, queue)
            subscriptions[sid] = row
            parts = ["SUB", pattern] + ([queue] if queue else []) + [sid]
            note(trace, ("subscribe", sid, owner, pattern, queue))
            same(peers[owner].flush((" ".join(parts) + "\r\n").encode()), [], "subscribe")
            stats["subscribe"] += 1

        for i in range(len(CLIENTS)):
            subscribe(i, ">")
        subscribe(0, "job.>", "jobs")
        subscribe(1, "job.*", "jobs")
        subscribe(2, "job.*.*", "backup")
        for step in range(1, steps + 1):
            action = rng.randrange(100)
            op = "choose"
            try:
                if not subscriptions or (action < 26 and len(subscriptions) < 32):
                    owner = rng.randrange(len(CLIENTS))
                    pattern = rng.choice(PATTERNS)
                    queue = rng.choice(QUEUES) if rng.randrange(3) == 0 else ""
                    op = ("sub", owner, pattern, queue)
                    subscribe(owner, pattern, queue)
                elif action < 47:
                    sid = rng.choice(tuple(subscriptions))
                    sub = subscriptions[sid]
                    if not sub.queue and sub.limit is None and rng.randrange(2):
                        sub.limit = sub.total + rng.randint(1, 3)
                        op = note(trace, ("limit", sid, sub.limit, sub.total))
                        command = f"UNSUB {sid} {sub.limit}\r\n"
                        stats["unsub_lifetime"] += 1
                    else:
                        op = note(trace, ("unsub", sid))
                        command = f"UNSUB {sid}\r\n"
                        del subscriptions[sid]
                        stats["unsub_immediate"] += 1
                    same(peers[sub.owner].flush(command.encode()), [], "unsubscribe")
                else:
                    sender = rng.randrange(len(CLIENTS))
                    subject = rng.choice(SUBJECTS)
                    reply = f"inbox.{step}" if rng.randrange(3) == 0 else ""
                    hdr = b""
                    if CLIENTS[sender][1] and rng.randrange(2):
                        hdr = f"NATS/1.0\r\nStep: {step}\r\n\r\n".encode()
                    body = payload(step)
                    op = note(trace, ("publish", sender, subject, reply, bool(hdr), body.hex()))
                    stats["publish"] += 1
                    stats["publish_headers"] += bool(hdr)
                    eligible = {sid: sub for sid, sub in subscriptions.items()
                                if matches(sub.pattern, subject) and
                                (sender != sub.owner or CLIENTS[sender][0])}
                    normal = {sid for sid, sub in eligible.items() if not sub.queue}
                    groups = {sub.queue for sub in eligible.values() if sub.queue}
                    seen, chosen = set(), set()
                    local = peers[sender].flush(publish(subject, body, reply, hdr))
                    for receiver, peer in enumerate(peers):
                        events = local if receiver == sender else peer.flush()
                        for event in events:
                            check(isinstance(event, M), f"unexpected: {event!r}")
                            sid = event.sid
                            check(sid in eligible, f"unmatched subscription {sid}: {subscriptions.get(sid)}")
                            sub = eligible[sid]
                            same(sub.owner, receiver, "connection owning SID")
                            header = hdr if CLIENTS[receiver][1] else b""
                            same(event, M(subject, sid, reply, header, body), "delivered frame")
                            if sub.queue:
                                check(sub.queue not in chosen, f"duplicate queue {sub.queue}")
                                chosen.add(sub.queue)
                            else:
                                check(sid not in seen, f"duplicate ordinary delivery {sid}")
                                seen.add(sid)
                    same(sorted(seen), sorted(normal), "ordinary fan-out")
                    same(sorted(chosen), sorted(groups), "exactly one per matching queue")
                    stats["plain_deliveries"] += len(normal)
                    stats["queue_deliveries"] += len(groups)
                    # Automatic budgets are only assigned to non-queue subscriptions:
                    # cross-run behavior may not depend on which queue member won.
                    for sid in sorted(normal):
                        sub = subscriptions[sid]
                        sub.total += 1
                        if sub.limit == sub.total:
                            del subscriptions[sid]
                            stats["auto_expired"] += 1
            except Exception as ex:
                raise AssertionError(f"core seed={seed} step={step} op={op!r}: {ex}") from ex
        for peer in peers:
            same(peer.flush(), [], "unexpected trailing delivery")
    check(stats["publish"] > 0, "no publishes in chosen prefix")
    return {"seed": seed, "steps": steps, "trace_sha256": trace.hexdigest(), "counts": dict(stats)}


def stream(exe, seed, steps, trace):
    rng = random.Random(seed)
    stats = collections.Counter()
    records = {}
    last = 0
    names = ["events." + x for x in ("a", "b", "c", "d", "e", "x.y")]
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
        c = stack.enter_context(js(exe, tmp))
        create(c, storage="file", max_msgs=11, max_msgs_per_subject=3)

        def verify():
            expected = dict(messages=len(records), first_seq=min(records, default=last + 1 if last else 0),
                            last_seq=last, consumer_count=0)
            same(state(c), expected, "stream state")

        def record(seq):
            subject, body, header = records[seq]
            get(c, {"seq": seq}, seq, subject, body, header)
            stats["read_exact"] += 1

        for step in range(1, steps + 1):
            op = "choose"
            try:
                if step in (steps // 3, steps * 2 // 3):
                    op = note(trace, ("restart", step))
                    stack.close()
                    c = stack.enter_context(js(exe, tmp))
                    stats["restart"] += 1
                    verify()
                    for seq in records:
                        record(seq)
                action = rng.randrange(100)
                if not records or action < 62:
                    subject = rng.choice(names)
                    last += 1
                    body = payload(step)
                    header = b"" if rng.randrange(2) else f"NATS/1.0\r\nNumber: {last}\r\n\r\n".encode()
                    op = note(trace, ("put", subject, last, body.hex(), bool(header)))
                    put(c, last, body, subject, header)
                    records[last] = subject, body, header
                    stats["publish"] += 1
                    same_subject = [i for i, r in records.items() if r[0] == subject]
                    if len(same_subject) > 3:
                        del records[same_subject[0]]
                        stats["per_subject_evictions"] += 1
                    if len(records) > 11:
                        del records[min(records)]
                        stats["global_evictions"] += 1
                elif action < 75:
                    seq = rng.choice(tuple(records))
                    op = note(trace, ("delete", seq))
                    same(api(c, "STREAM.MSG.DELETE.CASE", "stream_msg_delete", {"seq": seq})["success"], True)
                    del records[seq]
                    stats["delete"] += 1
                elif action < 88:
                    pattern = rng.choice(names + ["events.*", "events.>"])
                    keep = rng.randrange(3)
                    op = note(trace, ("purge", pattern, keep))
                    matched = [i for i, rec in records.items() if matches(pattern, rec[0])]
                    dropped = matched[:-keep] if keep else matched
                    data = api(c, "STREAM.PURGE.CASE", "stream_purge", {"filter": pattern, "keep": keep})
                    same(data["purged"], len(dropped), "filtered purge count")
                    for seq in dropped:
                        del records[seq]
                    stats["purge"] += 1
                    stats["purged_messages"] += len(dropped)
                else:
                    seq = rng.choice(tuple(records))
                    op = note(trace, ("get", seq))
                    record(seq)
                verify()
                stats["state_checks"] += 1
            except Exception as ex:
                raise AssertionError(f"stream seed={seed} step={step} op={op!r}: {ex}") from ex
        for seq in records:
            record(seq)
    check(stats["publish"] > 0, "no stream publishes")
    return {"seed": seed, "steps": steps, "trace_sha256": trace.hexdigest(), "counts": dict(stats)}


def consume(exe, seed, steps, trace, policy):
    """No redeliveries: keep ack_wait much longer than the bounded replay.

    Under this constraint the consumer and stream sequences coincide. Explicit
    acknowledgments can arrive out of order but may advance the floor only up to
    the earliest still-pending sequence minus one. AckAll clears a prefix.
    """
    rng = random.Random(seed)
    stats = collections.Counter()
    published = delivered = 0
    pending = {}
    with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
        c = stack.enter_context(js(exe, tmp))
        create(c, storage="file")
        durable(c, ack_policy=policy, ack_wait=300_000_000_000, max_ack_pending=32)

        def verify():
            floor = min(pending) - 1 if pending else delivered
            # The official broker can send a PubAck just before its consumer's
            # num_pending counter is advanced. Only that counter may converge;
            # never retry mutations, delivery, ack responses, or other fields.
            deadline = time.monotonic() + 0.5
            expected = {"delivered": {"consumer_seq": delivered, "stream_seq": delivered},
                        "ack_floor": {"consumer_seq": floor, "stream_seq": floor},
                        "num_ack_pending": len(pending)}
            while True:
                observed = consumer_state(c)
                waiting = observed.pop("num_pending")
                same(observed, expected, "durable position")
                if waiting == published - delivered:
                    break
                if time.monotonic() >= deadline:
                    same(waiting, published - delivered, "undelivered count after convergence")
                time.sleep(0.005)
            stats["state_checks"] += 1

        def acknowledge(seq):
            commit(c, pending[seq])
            if seq != min(pending):
                stats["out_of_order_acks"] += 1
            if policy == "all":
                for number in list(pending):
                    if number <= seq:
                        pending.pop(number)
            else:
                del pending[seq]
            stats["ack_requests"] += 1

        for step in range(1, steps + 1):
            op = "choose"
            try:
                if step in (steps // 3, steps * 2 // 3):
                    op = note(trace, ("restart", step, sorted(pending)))
                    stack.close()
                    c = stack.enter_context(js(exe, tmp))
                    stats["restart"] += 1
                    stats["pending_at_restart"] += len(pending)
                    verify()
                draw = rng.randrange(100)
                if pending and (draw >= 76 or len(pending) >= 31):
                    seq = rng.choice(tuple(pending))
                    op = note(trace, ("ack", policy, seq))
                    acknowledge(seq)
                elif delivered < published and draw >= 36:
                    delivered += 1
                    op = note(trace, ("fetch", delivered, published - delivered))
                    event = fetch(c)
                    delivery(event, seq=delivered, delivered=delivered, pending=published - delivered,
                             body=payload(delivered), subject=f"events.{delivered % 3}")
                    pending[delivered] = event
                    stats["fetch"] += 1
                else:
                    published += 1
                    name = f"events.{published % 3}"
                    op = note(trace, ("publish", published, name, payload(published).hex()))
                    put(c, published, payload(published), name)
                    stats["publish"] += 1
                verify()
            except Exception as ex:
                raise AssertionError(f"consume({policy}) seed={seed} step={step} op={op!r}: {ex}") from ex
        while pending:
            seq = max(pending)
            note(trace, ("drain_ack", policy, seq))
            acknowledge(seq)
            verify()
        stack.close()
        note(trace, ("final_reopen", published, delivered))
        c = stack.enter_context(js(exe, tmp))
        stats["restart"] += 1
        verify()
    return {"seed": seed, "steps": steps, "trace_sha256": trace.hexdigest(), "counts": dict(stats)}


def explicit(exe, seed, steps, trace):
    return consume(exe, seed, steps, trace, "explicit")


def cumulative(exe, seed, steps, trace):
    return consume(exe, seed, steps, trace, "all")


class Recorder:
    def __init__(self):
        self.buffer = bytearray()

    def update(self, value):
        self.buffer.extend(value)

    def hexdigest(self):
        return hashlib.sha256(self.buffer).hexdigest()


def execute(model, seed, steps, directory, oracle):
    def scenario(exe):
        trace = Recorder()
        try:
            return model(exe, seed, steps, trace)
        finally:
            if directory:
                side = "reference" if exe == oracle else "candidate"
                file = directory / f"{model.__name__}-{seed}-{side}.jsonl"
                file.write_bytes(trace.buffer)
    scenario.paired = False
    return scenario


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    parser.add_argument("--model", choices=("core", "stream", "explicit", "cumulative", "all"), default="all")
    parser.add_argument("--traces", type=Path, help="NEW directory for JSONL operation records")
    parser.add_argument("--seeds", type=int, nargs="+", default=[13, 71, 2026])
    parser.add_argument("--steps", type=int, default=200)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    if len(set(args.seeds)) != len(args.seeds) or args.steps < 5:
        parser.error("use distinct seeds and at least 5 steps")
    if args.traces:
        if args.traces.exists():
            parser.error("use a new directory for traces")
        args.traces.mkdir(parents=True)
    models = [f for f in (core, stream, explicit, cumulative) if args.model in ("all", f.__name__)]
    probes = {f"{m.__name__}.seed_{seed}": execute(m, seed, args.steps, args.traces, args.go.resolve())
              for m in models for seed in args.seeds}
    go = args.go.resolve()
    target = args.rust.resolve() if args.rust else None
    destination = args.report
    for path in (go, target):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            parser.error(f"executable not found: {path}")
    if destination and destination.resolve() in (go, target):
        parser.error("report and executables must differ")
    with tempfile.TemporaryDirectory() as d:
        if target:
            copied = Path(d) / target.name
            shutil.copyfile(target, copied)
            copied.chmod(0o700)
            target = copied
        args.report = Path(d) / "replay.json"
        result = compare(parser, args, probes, go, target)
        evidence = json.loads(args.report.read_text())
        evidence.update({"model_sha256": digest(Path(__file__)), "steps_per_seed": args.steps, "seeds": args.seeds})
        if destination:
            destination.write_text(json.dumps(evidence, indent=2) + "\n")
        return result


if __name__ == "__main__":
    raise SystemExit(main())
