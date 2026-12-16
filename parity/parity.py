#!/usr/bin/env python3
"""Black-box differential checks for nats-server v2.15.4. Fail closed on oracle/setup errors."""
from __future__ import annotations

import argparse
import base64
import collections
import hashlib
import json
import os
import platform
import re
import socket
import shutil
import tempfile
import time
from pathlib import Path

from wire import LOCAL, Message as M, Wire, check, enc, publish, run, same

from fetch_oracle import HERE, COMMIT, TAG_OBJECT, VERSION, ORACLE_SHA

CASES = {}


def case(suite, paired=False):
    def register(fn):
        name = f"{suite}.{fn.__name__}"
        check(name not in CASES, f"duplicate case {name}")
        fn.paired = paired
        CASES[name] = fn
        return fn
    return register


@case("core")
def greeting(exe):
    with run(exe) as clients:
        c = clients()
        info = c.info
        check(isinstance(info.get("server_id"), str) and info["server_id"], "missing server_id")
        check(isinstance(info.get("server_name"), str) and info["server_name"], "missing server_name")
        check(isinstance(info.get("version"), str) and info["version"], "missing version")
        check(isinstance(info.get("client_id"), int) and info["client_id"] > 0, "client_id")
        same(info["port"], clients.port, "advertised client port")
        same(info["host"], LOCAL, "advertised host")
        fields = ("proto", "headers", "max_payload")
        return same({k: info.get(k) for k in fields},
                    {"proto": 1, "headers": True, "max_payload": 1048576}, "core INFO")


@case("core")
def connect_null_options(exe):
    # async-nats serializes unset optional values as null, not only as absent keys.
    with run(exe) as clients:
        with Wire(socket.create_connection((LOCAL, clients.port), timeout=3)) as c:
            c.send(b'CONNECT {"protocol":1,"verbose":false,"name":null,"user":null,'
                   b'"pass":null,"auth_token":null}\r\nPING\r\n')
            return same(c.event(), b"PONG", "CONNECT tolerates null optionals")


@case("core")
def inline_ping(exe):
    with run(exe) as clients:
        c = clients()
        c.send(b"pInG\r\nPING\r\nPONG\r\nPING\r\n")
        return same([c.event() for _ in range(3)], [b"PONG"] * 3, "PING/PONG")


@case("core")
def binary_and_empty(exe):
    with run(exe) as clients:
        c = clients()
        body = b"\x00\xffOK\r\nPING\r\n\r\n"
        events = c.flush(b"SUB bytes 11\r\n" + publish("bytes", body, "r") + publish("bytes"))
        return same(events, [M("bytes", "11", "r", body=body), M("bytes", "11")], "binary/empty")


@case("core")
def fragmented(exe):
    with run(exe) as clients:
        c = clients()
        for block in (b"su", b"b\tm.1\tC\r", b"\npu", b"b m.1 5\r\nab", b"\x00", b"cd\r", b"\n"):
            c.send(block)
        return same(c.flush(), [M("m.1", "C", body=b"ab\x00cd")], "incremental writes")


@case("core")
def wildcard_overlap(exe):
    with run(exe) as clients:
        c = clients()
        subjects = ["a", "a.b", "a.b.c", "b.a"]
        frames = b"SUB a.* one\r\nSUB a.> many\r\nSUB > all\r\n"
        events = c.flush(frames + b"".join(publish(s) for s in subjects))
        expected = [M(s, "all") for s in subjects] + [M("a.b", "one"), M("a.b", "many"), M("a.b.c", "many")]
        return same(sorted(events), sorted(expected), "overlapping wildcard deliveries")


@case("core")
def echo_off(exe):
    with run(exe) as clients:
        a, b = clients(echo=False), clients()
        same(a.flush(b"SUB echo A\r\n"), [])
        same(b.flush(b"SUB echo B\r\n"), [])
        same(a.flush(publish("echo", b"other")), [], "suppressed own publication")
        got = same(b.event(), M("echo", "B", body=b"other"))
        same(b.flush(publish("echo", b"return")), [M("echo", "B", body=b"return")])
        return [got, same(a.event(), M("echo", "A", body=b"return"))]


@case("core")
def unsubscribe_total(exe):
    with run(exe) as clients:
        c = clients()
        same(c.flush(b"SUB f aa\r\n" + publish("f", b"0")), [M("f", "aa", body=b"0")])
        result = c.flush(b"UNSUB aa 2\r\n" + publish("f", b"1") + publish("f", b"2"))
        same(result, [M("f", "aa", body=b"1")], "UNSUB counts lifetime deliveries")
        same(c.flush(b"SUB f bb\r\nUNSUB bb\r\n" + publish("f")), [], "immediate unsubscribe")
        return result


@case("core")
def header_passthrough(exe):
    with run(exe) as clients:
        c = clients()
        hdr = b"NATS/1.0\r\nX-Id: alpha\r\nX-Id: beta\r\n\r\n"
        got = c.flush(b"SUB h hdr\r\n" + publish("h", b"a\x00b", "reply", hdr) + publish("h", header=hdr))
        return same(got, [M("h", "hdr", "reply", hdr, b"a\x00b"), M("h", "hdr", header=hdr)])


@case("core")
def header_downgrade(exe):
    with run(exe) as clients:
        a, b = clients(), clients(headers=False)
        same(b.flush(b"SUB h plain\r\n"), [])
        hdr = b"NATS/1.0\r\nX-Name: alpha\r\n\r\n"
        same(a.flush(publish("h", b"hello", "r", hdr)), [])
        return same(b.event(), M("h", "plain", "r", body=b"hello"), "plain client sees only body")


@case("core")
def no_responders(exe):
    with run(exe) as clients:
        a = clients(no_responders=True)
        got = a.request("missing", b"?")
        same(got.body, b"")
        check(got.header.startswith(b"NATS/1.0 503"), "no responders must use 503")
        return got


@case("core")
def request_reply(exe):
    with run(exe) as clients:
        requester, responder = clients(), clients()
        same(responder.flush(b"SUB ask 2\r\n"), [])
        same(requester.flush(b"SUB r.> 1\r\n" + publish("ask", b"?", "r.a")), [])
        request = same(responder.event(), M("ask", "2", "r.a", body=b"?"))
        same(responder.flush(publish(request.reply, b"yes")), [])
        return same(requester.event(), M("r.a", "1", body=b"yes"))


@case("core")
def queues(exe):
    with run(exe) as clients:
        c = clients()
        frames = b"SUB q.> team a\r\nSUB q.x team b\r\nSUB q.x other c\r\nSUB q.x d\r\n"
        payloads = [str(i).encode() for i in range(12)]
        events = c.flush(frames + b"".join(publish("q.x", body) for body in payloads))
        groups = {"a": "team", "b": "team", "c": "other", "d": "fan-out"}
        # Queue selection is intentionally nondeterministic. Verify the full multiset per payload.
        for ev in events:
            same(ev, M("q.x", ev.sid, body=ev.body))
        got = sorted((groups[ev.sid], ev.body) for ev in events)
        return same(got, sorted((g, b) for g in set(groups.values()) for b in payloads), "one per queue")


@case("core")
def verbose(exe):
    with run(exe) as clients:
        c = clients(verbose=True)
        return same(c.flush(b"SUB ack A\r\nUNSUB A\r\n" + publish("ack", b"x")),
                    [b"+OK"] * 3, "verbose acknowledgments")


import ops_cases
ops_cases.install(case)
import js_cases
js_cases.install(case)
import topology_cases
topology_cases.install(case)
import transport_cases
transport_cases.install(case)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for data in iter(lambda: f.read(65536), b""):
            h.update(data)
    return h.hexdigest()


def harness_digest():
    h = hashlib.sha256()
    files = [HERE / f for f in ("fetch_oracle.py", "parity.py", "wire.py")]
    files += sorted(HERE.glob("*_cases.py"))
    for path in files:
        h.update(path.name.encode() + b"\0" + path.read_bytes() + b"\0")
    return h.hexdigest()


def normalized(value):
    if isinstance(value, bytes):
        return {"b64": base64.b64encode(value).decode()}
    if isinstance(value, dict):
        return {k: normalized(v) for k, v in sorted(value.items())}
    if isinstance(value, (tuple, list)):
        return [normalized(v) for v in value]
    return value


def observe(fn, exe, oracle):
    start = time.monotonic()
    result = {}
    try:
        value = fn(exe, oracle) if fn.paired else fn(exe)
        check(value is not None, "case returned no evidence")
        result["observed"] = normalized(value)
    except Exception as ex:
        detail = f"{type(ex).__name__}: {ex}"
        # Include the actual discrepancy first, not 1 KiB of matching response data.
        detail = re.sub(r"(/[^/\s:]+)*/(?:tmp[a-zA-Z0-9_-]+|nats-parity-[A-Za-z0-9_-]+)(?=/|\b)",
                        "<fixture>", detail)
        result["error"] = detail[:2000]
    result["elapsed_ms"] = round(1000 * (time.monotonic() - start))
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--list", action="store_true", help="display probe names without running them")
    mode.add_argument("--rust", type=Path, help="path to the candidate executable")
    mode.add_argument("--oracle-only", action="store_true", help="verify the probes only; NOT parity")
    ap.add_argument("--suite", default="all", help="one suite, one full case ID, or comma-separated list")
    ap.add_argument("--report", type=Path, help="machine-readable JSON with evidence")
    args = ap.parse_args()
    suites = set(args.suite.split(","))
    possible = set(CASES) | {s.split(".")[0] for s in CASES} | {"all"}
    if not suites <= possible:
        ap.error(f"unknown selector(s): {sorted(suites - possible)}")
    tests = {k: v for k, v in CASES.items() if {"all", k, k.split(".")[0]} & suites}
    if not tests:
        ap.error("no checks selected")
    if args.list:
        print("\n".join(tests))
        return 0
    go = args.go.resolve()
    rust = args.rust.resolve() if args.rust is not None else None
    if args.report and args.report.resolve() in (go, rust):
        ap.error("report and executable paths must differ")
    for path in (go, rust):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            ap.error(f"executable not found: {path}")
    # Freeze the candidate before taking its digest: a concurrent cargo build may
    # replace the original path halfway through a multi-case run.
    with tempfile.TemporaryDirectory(prefix="nats-parity-") as tmp:
        if rust:
            copy = Path(tmp) / rust.name
            shutil.copyfile(rust, copy)
            copy.chmod(0o700)
            rust = copy
        return compare(ap, args, tests, go, rust)


def compare(ap, args, tests, go, rust):
    if digest(go) != ORACLE_SHA:
        ap.error("reference must be the exact official v2.15.4 linux-amd64 executable")
    if rust and digest(rust) == ORACLE_SHA:
        ap.error("candidate is identical to the Go oracle")
    report = {"schema": 2, "harness_sha256": harness_digest(), "tag_object": TAG_OBJECT, "reference": f"v{VERSION}", "commit": COMMIT, "oracle_sha256": ORACLE_SHA,
              "rust_sha256": digest(rust) if rust else None, "platform": platform.platform(),
              "mode": "differential" if rust else "oracle-only", "cases": {}}
    for name, fn in tests.items():
        ref = observe(fn, go, go)
        result = {"reference": ref}
        if "error" in ref:
            verdict = "ORACLE_ERROR"
        elif not rust:
            verdict = "ORACLE_OK"
        else:
            candidate = observe(fn, rust, go)
            result["candidate"] = candidate
            if "error" in candidate:
                verdict = "CANDIDATE_ERROR"
            else:
                verdict = "MATCH" if ref["observed"] == candidate["observed"] else "DIFFERENT"
        result["verdict"] = verdict
        report["cases"][name] = result
        print(f"{verdict:16} {name}", flush=True)
        if verdict in ("DIFFERENT", "CANDIDATE_ERROR", "ORACLE_ERROR"):
            if verdict == "DIFFERENT":
                print(json.dumps(result, ensure_ascii=False)[:1600], flush=True)
            else:
                side = "reference" if verdict == "ORACLE_ERROR" else "candidate"
                print(result[side]["error"], flush=True)
    totals = collections.Counter(row["verdict"] for row in report["cases"].values())
    report["counts"] = dict(totals)
    by_suite = collections.defaultdict(collections.Counter)
    for name, row in report["cases"].items():
        by_suite[name.split(".")[0]][row["verdict"]] += 1
    report["by_suite"] = {key: dict(counts) for key, counts in by_suite.items()}
    print(report["mode"], dict(totals))
    if args.report:
        args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    if totals["ORACLE_ERROR"]:
        return 2
    return int(bool(totals["DIFFERENT"] or totals["CANDIDATE_ERROR"]))


if __name__ == "__main__":
    raise SystemExit(main())
