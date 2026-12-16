#!/usr/bin/env python3
"""Probe real client backpressure on dedicated, synthetic IPv4 loopback servers.

This test intentionally stops reading one local TCP socket. It requires a Linux
host whose per-socket buffering is smaller than one test frame. A reference
that never blocks is an oracle failure, not evidence of a match.
"""
import argparse
from collections import Counter
from functools import partial
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from config_effects import ORACLE_SHA, digest
from lifecycle import CFG
from ops_cases import http
from wire import LOCAL, TIMEOUT, Wire, check, publish, run, same


def check_reload(exe, policy, expected):
    with tempfile.TemporaryDirectory() as d:
        old = Path(d) / "base.conf"
        new = Path(d) / "next.conf"
        old.write_text('host: "127.0.0.1"\nwrite_deadline: "200ms"\n')
        new.write_text(old.read_text() + 'write_timeout: ' + policy + '\n')
        child = subprocess.run([str(exe), "-t", "-c", str(old), "--test_reload", str(new)],
                               cwd=d, timeout=5, capture_output=True, stdin=subprocess.DEVNULL)
        return same(child.returncode, expected, "reload validation")


def wait_for(test, why):
    end = time.monotonic() + 4
    while True:
        found = test()
        if found:
            return found
        check(time.monotonic() < end, why)
        time.sleep(.005)


def inspect(launch, sid, reason):
    view = http(launch, "/varz")
    # The socket can advance through several deadlines before stopping.
    # Compare the policy and consistency of counts, not machine-dependent
    # write boundaries or clock times.
    count = view["slow_consumers"]
    same(view["slow_consumer_stats"]["clients"], count, "client deadline count")
    accounts = http(launch, "/accstatz?include_unused=1")["account_statz"]
    account, = [a for a in accounts if a["acc"] == "A"]
    same(account["slow_consumers"], count, "account deadline count")
    closed = http(launch, "/connz?state=closed")
    rows = [c for c in closed.get("connections", []) if c["cid"] == sid]
    same([row["reason"] for row in rows], [reason] if reason else [], "close reason")
    return count


def flow(exe, policy, never_drain=False):
    cfg = CFG + 'max_payload: 8388608\nmax_pending: 67108864\nwrite_deadline: "350ms"\n'
    if policy is not None:
        cfg += f'write_timeout: "{policy}"\n'
    with run(exe, config=cfg, monitor=True) as launch:
        advertised = http(launch, "/varz").get("write_timeout")
        same(advertised, policy if policy in ("close", "retry") else None)
        sys = launch(user="observer", **{"pass": "observer-example"})
        same(sys.flush(b"SUB $SYS.ACCOUNT.A.DISCONNECT 2\r\n"), [])
        s = socket.socket()
        s.settimeout(TIMEOUT)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        s.connect((LOCAL, launch.port))
        with Wire(s) as reader:
            reader.connect(user="tenant", **{"pass": "tenant-example"})
            cid = reader.info["client_id"]
            same(reader.flush(b"SUB test 1\r\n"), [])
            pub = launch(user="tenant", **{"pass": "tenant-example"})
            body = bytes(range(256)) * 24576
            same(pub.flush(publish("test", body)), [], "producer barrier")
            wait_for(lambda: http(launch, "/varz")["slow_consumers"] > 0,
                     "no client deadline event within the observation window")
            if policy == "retry" and not never_drain:
                msg = reader.event()
                same((msg.subject, msg.sid), ("test", "1"))
                check(msg.body == body, "missing or duplicated prefix after retry")
                same(pub.flush(publish("test", b"next")), [])
                following = reader.event()
                same((following.subject, following.sid, following.body), ("test", "1", b"next"))
                same(reader.flush(), [], "post-retry framing or duplicate")
                check(inspect(launch, cid, None) >= 1, "unreported retry")
                return {"policy": advertised, "event": "resume", "ordered_bytes": len(body) + 4}
            msg = sys.event()
            event = json.loads(msg.body)
            same(event["client"]["id"], cid)
            reason = "Slow Consumer (Write Deadline)"
            same(event["reason"], reason, "advisory reason")
            count = inspect(launch, cid, reason)
            if never_drain:
                check(count >= 2, "no retry before zero-progress timeout")
            else:
                same(count, 1, "close policy must not retry")
            # EOF with a strict prefix is observable; a timeout is not rollback.
            try:
                reader.event()
            except EOFError:
                check(0 < len(reader.buf) < len(body), "expected only part of the frame")
                check(body.startswith(reader.buf), "wrong partial delivery")
            else:
                raise AssertionError("closed connection unexpectedly delivered a complete frame")
            same(pub.flush(), [], "unrelated publisher")
            return {"policy": advertised, "event": "partial+closed", "reason": reason,
                    "count": "multiple" if never_drain else "one"}


def cases():
    for key, option, rc in [
        ("explicit_default", '"default"', 0), ("close_restart", '"close"', 3),
        ("retry_restart", '"retry"', 3), ("wrong_case", '"Retry"', 1),
        ("unknown", '"drop"', 1), ("not_text", "false", 1)
    ]:
        yield "reload." + key, partial(check_reload, policy=option, expected=rc)
    for mode in (None, "default", "close", "retry"):
        yield "flow." + (mode or "implicit"), partial(flow, policy=mode)
    yield "flow.stalled_retry", partial(flow, policy="retry", never_drain=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    oracle, candidate = args.go.resolve(), args.rust.resolve()
    same(digest(oracle), ORACLE_SHA, "v2.15.4 baseline")
    sha = digest(candidate)
    check(sha != ORACLE_SHA, "candidate must not be the oracle")
    out = {"go_sha256": ORACLE_SHA, "rust_sha256": sha,
           "scripts": {p: digest(Path(__file__).with_name(p)) for p in
                       ("write_timeout.py", "config_effects.py", "lifecycle.py", "wire.py", "ops_cases.py")},
           "cases": {}}
    counts = Counter()
    for name, fn in cases():
        row = out["cases"][name] = {}
        try:
            row["expected"] = fn(oracle)
        except Exception as error:
            row.update(status="ORACLE_ERROR", error=str(error)[:300])
        else:
            try:
                row["actual"] = fn(candidate)
            except Exception as error:
                row.update(status="CANDIDATE_ERROR", error=str(error)[:300])
            else:
                row["status"] = "MATCH" if row["actual"] == row["expected"] else "DIFFERENT"
        counts[row["status"]] += 1
        print(name, row["status"], row.get("error", ""), flush=True)
    same(digest(oracle), ORACLE_SHA, "changed reference")
    same(digest(candidate), sha, "changed candidate")
    out["summary"] = dict(counts)
    args.report.write_text(json.dumps(out, indent=2, ensure_ascii=False, sort_keys=True) + "\n")
    print(json.dumps(out["summary"]))
    return 0 if counts["MATCH"] == len(out["cases"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
