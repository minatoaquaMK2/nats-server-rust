#!/usr/bin/env python3
"""Runtime effects for the six groups where only some config aliases initially parsed."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import tempfile
from unittest.mock import patch

from fetch_oracle import HERE
from js_cases import answer, create, get, put
from ops_cases import http
from parity import compare, digest
from wire import LOCAL, Message as M, check, ports, publish, run, same


def mapping(exe, key):
    with run(exe, config=key + ' { "orders.>": "events.>" }\n') as clients:
        c = clients()
        return same(c.flush(b"SUB events.> out\r\nSUB orders.> old\r\n" + publish("orders.a", b"mapped")),
                    [M("events.a", "out", body=b"mapped")])


def monitoring(exe, key):
    port, monitor = ports(2)
    with run(exe, config=f"{key}: {monitor}\n", client_port=port) as clients:
        c = clients()
        clients.http_port = monitor
        data = http(clients, "/varz")
        same(data["server_id"], c.info["server_id"])
        same(data["http_port"], monitor)
        return same(http(clients, "/healthz"), {"status": "ok"})


def store(exe, key):
    with tempfile.TemporaryDirectory() as d, patch.dict(os.environ, {"TMPDIR": d}):
        subdir = Path(d) / "fixture-store"
        cfg = f'{key}: "{subdir}"\njetstream: enabled\n'
        with run(exe, config=cfg, directory=d) as s:
            c = s(no_responders=True)
            same(c.info.get("jetstream"), True)
            create(c, storage="file")
            put(c, 1, b"persisted")
        check(subdir.is_dir() and any(p.is_file() for p in subdir.rglob("*")),
              "no persistent files inside the configured store directory")
        with run(exe, config=cfg, directory=d) as s:
            c = s(no_responders=True)
            return get(c, {"seq": 1}, 1, "events.a", b"persisted")


def pid(exe, key):
    with tempfile.TemporaryDirectory() as d:
        pidfile = Path(d) / "server.pid"
        with run(exe, config=f'{key}: "{pidfile}"\n', directory=d) as clients:
            clients()
            same(int(pidfile.read_text().strip()), clients.process.pid)
        return {"correct_live_pid": True, "present_after_exit": pidfile.exists()}


def designated_account(exe, key):
    config = f'{key}: MY_SYS\naccounts {{ MY_SYS: {{ users: [{{ user: audit, password: fixture }}] }} }}\n'
    with run(exe, config=config, monitor=True) as clients:
        c = clients(user="audit", **{"pass": "fixture"}, no_responders=True)
        data = http(clients, "/accountz")
        same(data["system_account"], "MY_SYS", "designated system account")
        response = answer(c, "$SYS.REQ.SERVER.PING.HEALTHZ", {})
        same(response["server"]["id"], c.info["server_id"])
        return same(response["data"], {"status": "ok", "status_code": 200})


def no_system(exe, key):
    with run(exe, config=f"{key}: true\n", monitor=True) as clients:
        c = clients(no_responders=True)
        data = http(clients, "/accountz")
        check(not data.get("system_account"), f"unexpected system account: {data}")
        response = c.request("$SYS.REQ.USER.INFO", b"{}")
        check(response.header.startswith(b"NATS/1.0 503") and not response.body,
              "unexpected system service response")
        return sorted(data["accounts"])


def scenario(checker, name):
    def check_alias(exe):
        return checker(exe, name)
    check_alias.paired = False
    return check_alias


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    save = args.report
    oracle = args.go.resolve()
    target = args.rust.resolve() if args.rust else None
    for path in (oracle, target):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            parser.error(f"not executable: {path}")
    if save and save.resolve() in (oracle, target):
        parser.error("report and executables must differ")
    groups = {mapping: ("mappings", "maps"), monitoring: ("http_port", "monitor_port"),
              store: ("store_dir", "storedir"), pid: ("pidfile", "pid_file"),
              designated_account: ("system_account", "system"),
              no_system: ("no_system_account", "no_system", "no_sys_acc")}
    tests = {"effect." + key: scenario(fn, key) for fn, keys in groups.items() for key in keys}
    with tempfile.TemporaryDirectory() as tmp:
        if target:
            copied = Path(tmp) / target.name
            shutil.copyfile(target, copied)
            copied.chmod(0o700)
            target = copied
        args.report = Path(tmp) / "alias.json"
        rc = compare(parser, args, tests, oracle, target)
        report = json.loads(args.report.read_text())
        report["alias_runtime_sha256"] = digest(Path(__file__))
        if save:
            save.write_text(json.dumps(report, indent=2) + "\n")
        raise SystemExit(rc)
