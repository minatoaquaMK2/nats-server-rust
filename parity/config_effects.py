#!/usr/bin/env python3
"""Extra local process checks for CONNECT byte limits and SYS server properties."""
import argparse
from collections import Counter
from functools import partial
import hashlib
import json
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time

from lifecycle import CFG
from ops_cases import http
from wire import LOCAL, TIMEOUT, Wire, check, enc, run, same

ORACLE_SHA = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
PROPS = """server_tags: ["Z", "a", "Z", "z", "  X y ", "AsIa:Sea", "", "  ", "İstanbul", "Ünicode"]
server_metadata: { Zone: "SG", Foo: "x" }
"""
LABELS = {"tags": ["z", "a", "x y", "asia:sea", "istanbul", "ünicode"],
          "metadata": {"Foo": "x", "Zone": "SG"}}


def verify_config(exe, config, accepted):
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "server.conf"
        path.write_text(config + "\n")
        result = subprocess.run([str(exe), "-t", "-c", str(path)], cwd=d, timeout=5,
                                stdin=subprocess.DEVNULL, capture_output=True)
        check(result.returncode >= 0, "configuration check terminated abnormally")
        return same(result.returncode == 0, accepted, config)


def raw_connect(launch, limit, size, login=False):
    base = '{"verbose":false,"name":"蓝海"}'.encode()
    if login:
        base = base[:-1] + b',"user":"tenant","pass":"tenant-example"}'
    arg = base[:-2] + b"x" * (size - len(base)) + base[-2:] if not login else (
        base[:-1] + b" " * (size - len(base)) + b"}")
    same(len(arg), size, "padded CONNECT size")
    with Wire(socket.create_connection((LOCAL, launch.port), timeout=TIMEOUT)) as c:
        c.send(b"cOnNeCt \t " + arg + b"\r\nPING\r\n")
        if size <= limit:
            same(c.event(), b"PONG", "in-budget CONNECT")
            return "PONG"
        same(c.event(), b"-ERR 'maximum control line exceeded'", "oversize CONNECT")
        try:
            c.event()
        except (EOFError, ConnectionResetError):
            return "ERR+closed"
        raise AssertionError("oversize CONNECT did not close")


def limits(exe, control, connect, limit):
    cfg = f"max_control_line: {control}\n"
    if connect is not None:
        cfg += f"max_connect_line: {connect}\n"
    with run(exe, config=cfg, monitor=True) as launch:
        varz = http(launch, "/varz")
        actual = {k: varz[k] for k in ("max_control_line", "max_connect_line")}
        same(actual, {"max_control_line": control or 4096, "max_connect_line": limit})
        actual["byte_boundaries"] = {
            str(n): raw_connect(launch, limit, n) for n in (limit - 1, limit, limit + 1)}
        return actual


def labels(obj):
    return {k: obj[k] for k in ("tags", "metadata") if k in obj}


def observer(launch):
    return launch(user="observer", **{"pass": "observer-example"}, no_responders=True)


def properties(exe, cfg, expected):
    with run(exe, config=CFG + cfg, monitor=True) as launch:
        sys = observer(launch)
        same(labels(sys.info), {}, "client INFO")
        same(labels(http(launch, "/varz")), expected, "/varz")
        req = json.loads(sys.request("$SYS.REQ.SERVER.PING.VARZ", b"{}").body)
        for key in ("server", "data"):
            same(labels(req[key]), expected, "SYS VARZ " + key)
        same(sys.flush(b"SUB $SYS.ACCOUNT.A.CONNECT 1\r\nSUB $SYS.ACCOUNT.A.DISCONNECT 2\r\n"), [])
        actor = launch(user="tenant", **{"pass": "tenant-example"})
        same(labels(actor.info), {}, "tenant INFO")
        msg = sys.event()
        same(msg.sid, "1")
        same(labels(json.loads(msg.body)["server"]), expected, "SYS CONNECT")
        req = json.loads(actor.request("$SYS.REQ.USER.INFO", b"{}").body)
        same(labels(req["server"]), expected, "USER.INFO")
        actor.sock.close()
        msg = sys.event()
        same(msg.sid, "2")
        same(labels(json.loads(msg.body)["server"]), expected, "SYS DISCONNECT")
        return expected


def request(sys, op, query, expected, props):
    subject = "$SYS.REQ.SERVER.PING." + op
    # A filtered server has seen the query; a 503 is not equivalent to silence.
    try:
        if expected == "silent":
            sys.sock.settimeout(0.20)
        msg = sys.request(subject, enc(query))
        check(msg.body, f"{subject} {query!r}: unexpected status {msg.header!r}")
        payload = json.loads(msg.body)
        if "error" in payload:
            observed = payload["error"]["code"]
        else:
            same(labels(payload["server"]), props, subject)
            check(("statsz" if op == "STATSZ" else "data") in payload, "missing SYS result")
            observed = "reply"
    except TimeoutError:
        observed = "silent"
    finally:
        sys.sock.settimeout(TIMEOUT)
        same(sys.flush(b"UNSUB req\r\n"), [], "late SYS result")
    return same(observed, expected, f"{op} {query}")


def filters(exe, op):
    cases = [({"tags": ["  AsIa:Sea ", "A"]}, "reply"),
             ({"tags": ["a", "missing"]}, "silent")]
    if op == "VARZ":
        cases += [({"tags": ["üNICODE"]}, "reply"), ({"tags": ["asia:*"]}, "silent"),
                  ({"tags": ["asia"]}, "silent"), ({"tags": [""]}, "silent"),
                  ({"tags": [None]}, "silent"), ({"tags": []}, "reply"),
                  ({"tags": None}, "reply"), ({"domain": "other"}, "silent"),
                  ({"server_name": "missing"}, "silent"), ({"tags": "a"}, 400),
                  ({"tags": ["missing", 7]}, 400), ({"server_name": True}, 400)]
    with run(exe, config=CFG + PROPS) as launch:
        sys = observer(launch)
        return [[query, request(sys, op, query, expected, LABELS)] for query, expected in cases]


def reload(exe):
    with run(exe, config=CFG + PROPS, monitor=True) as launch:
        sys = observer(launch)
        request(sys, "VARZ", {"tags": ["a"]}, "reply", LABELS)
        new = {"tags": ["new"], "metadata": {"Zone": "q"}}
        (launch.root / "parity.conf").write_text(CFG + 'server_tags: "NEW"\n'
                                               'server_metadata: {Zone: "q"}\nmax_connect_line: 220\n')
        launch.process.send_signal(signal.SIGHUP)
        deadline = time.monotonic() + 3
        while True:
            view = http(launch, "/varz")
            if labels(view) == new and view.get("max_connect_line") == 220:
                break
            check(time.monotonic() < deadline, "new properties were not installed")
            time.sleep(.01)
        request(sys, "VARZ", {"tags": ["a"]}, "silent", new)
        request(sys, "VARZ", {"tags": ["New"]}, "reply", new)
        return {"labels": new, "connect_after_reload": [
            raw_connect(launch, 220, n, login=True) for n in (220, 221)]}


def cases():
    for key, cfg, accept in [
        ("scalar_tag", 'server_tags: "zone:1"', True),
        ("number_tag", "server_tags: 1", False),
        ("mixed_tags", 'server_tags: ["n", 123]', False),
        ("numeric_meta", "server_metadata: {x: 1}", False),
        ("bad_meta", 'server_metadata: "a"', False),
        ("quoted_limit", 'max_connect_line: "8"', False),
        ("zero_limit", "max_connect_line: 0", True),
        ("negative_limit", "max_connect_line: -2", False),
        ("signed_limit", "max_connect_line: 2147483647", True),
        ("overflow_limit", "max_connect_line: 2147483648", False),
    ]:
        yield "validation." + key, partial(verify_config, config=cfg, accepted=accept)
    for control, connect, effective in [(96, 80, 80), (50, 100, 100), (96, 0, 96),
                                        (96, None, 96), (4096, 8192, 8192), (0, None, 4096)]:
        yield f"limits.{control}.{connect}", partial(
            limits, control=control, connect=connect, limit=effective)
    for key, cfg, expected in [
        ("array", PROPS, LABELS),
        ("single", 'server_tags: "ZONE:1"\nserver_metadata: {}\n', {"tags": ["zone:1"]}),
        ("empty", 'server_tags: []\nserver_metadata: {}\n', {}),
    ]:
        yield "properties." + key, partial(properties, cfg=cfg, expected=expected)
    for op in ("VARZ", "CONNZ", "HEALTHZ", "STATSZ", "JSZ"):
        yield "filter." + op, partial(filters, op=op)
    yield "reload", reload


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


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
                       ("config_effects.py", "lifecycle.py", "wire.py", "ops_cases.py")},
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
