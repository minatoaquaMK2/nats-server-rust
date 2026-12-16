#!/usr/bin/env python3
"""Independent live effects of NATS logging, advertisements and HTTPS settings."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
from http.client import HTTPResponse
import json
import os
from pathlib import Path
import re
import shutil
import socket
import tempfile
import time
from unittest.mock import patch

from fetch_oracle import HERE
from ops_cases import http
from parity import compare, digest
from transport_cases import certificate, opened, roundtrip
from wire import LOCAL, TIMEOUT, Message as M, Wire, check, ports, publish, run, same


def https_get(port, ctx, path):
    # Connect only to the numeric loopback address, verify the generated localhost SAN.
    with opened(port) as sock, ctx.wrap_socket(sock, server_hostname="localhost") as conn:
        conn.sendall(f"GET {path} HTTP/1.1\r\nHost: localhost:{port}\r\nConnection: close\r\n\r\n".encode())
        with HTTPResponse(conn) as response:
            response.begin()
            same(response.status, 200, path)
            return json.loads(response.read())


def secure_monitor(exe, option, material):
    local, monitor = ports(2)
    directory, stanza, ctx = material
    cli = option.startswith("-")
    args = [option, str(monitor)] if cli else []
    config = "tls { " + stanza + " }\n"
    if not cli:
        value = f'"{LOCAL}:{monitor}"' if option == "https" else str(monitor)
        config += f"{option}: {value}\n"
    prefix = "/observe" if option == "https" else ""
    if prefix:
        config += f'http_base_path: "{prefix}"\n'
    with run(exe, config=config, args=args, directory=directory, client_port=local) as s:
        with opened(s.port) as sock, Wire(sock) as c:
            same(c.info["tls_required"], True, "client INFO")
            same(len(c.buf), 0)
            c.sock = ctx.wrap_socket(sock, server_hostname="localhost")
            roundtrip(c.connect())
            health = https_get(monitor, ctx, prefix + "/healthz")
            same(health, {"status": "ok"})
            stats = https_get(monitor, ctx, prefix + "/varz")
            same(stats["server_id"], c.info["server_id"], "same client and monitoring process")
            return {
                "tls_client_message": True, "https_health": health["status"],
                "https_port_correct": stats["https_port"] == monitor,
                "plain_http_port_zero": stats["http_port"] == 0,
                "client_port_correct": stats["port"] == local,
                "tls_client_required": stats.get("tls_required", False),
                "base_path": stats.get("http_base_path", ""),
            }


def advertise(exe, source, host):
    active, announced = ports(2)
    value = f"{host}:{announced}"
    cfg = f'client_advertise: "{value}"\n' if source == "config" else None
    args = [] if cfg else ["--client_advertise", value]
    with run(exe, args=args, config=cfg, monitor=True, client_port=active) as clients:
        c = clients()
        roundtrip(c)
        stats = http(clients, "/varz")
        same(stats["server_id"], c.info["server_id"])
        return {"client_host": c.info["host"], "client_announced_port": c.info["port"] == announced,
                "monitor_host": stats["host"], "monitor_announced_port": stats["port"] == announced,
                "separate_bound_port": clients.port != announced}


BODY = b"entry001abcdef0123456789"
HDR = b"NATS/1.0\r\nFixture-Key: fixture-tag\r\n\r\n"
SUB = b"SUB trial.> sid\r\n"
SUBJECT = "trial.message"


def send_sample(c):
    same(c.flush(SUB + publish(SUBJECT, BODY) + publish(SUBJECT, b"more-fixture-body", header=HDR)),
         [M(SUBJECT, "sid", body=BODY), M(SUBJECT, "sid", header=HDR, body=b"more-fixture-body")])


def trace(exe, args, cfg):
    with tempfile.TemporaryDirectory() as d:
        log = Path(d, "fixture.log")
        if cfg is None:
            cmd = ["--log", str(log), *args]
            conf = None
        else:
            cmd = list(args)
            conf = f'log_file: "{log}"\n' + cfg
        with run(exe, args=cmd, config=conf, directory=d) as clients:
            send_sample(clients())
        text = log.read_text()
        check("[INF]" in text, "missing informational log record")
        lines = [l for l in text.splitlines() if "[TRC]" in l]
        traced = "\n".join(lines)
        # Stable projections only, not credentials, generated IDs, whole log lines, or timestamps.
        return {"debug": "[DBG]" in text,
                "trace_subscription": "SUB trial.>" in traced,
                "trace_publish": "PUB trial.message " in traced,
                "trace_delivery": "MSG trial.message " in traced,
                "full_payload": BODY.decode() in traced,
                "payload_prefix": BODY[:8].decode() in traced,
                "ninth_byte_visible": BODY[:9].decode() in traced,
                "header_message_body": "more-fixture-body" in traced,
                "header_key": "Fixture-Key" in traced, "header_value": "fixture-tag" in traced,
                "system_subjects": any("$SYS." in l for l in lines)}


def timestamps(exe, option):
    with tempfile.TemporaryDirectory() as d, patch.dict(os.environ, {"TZ": "Asia/Singapore"}):
        log = Path(d, "fixture.log")
        start = time.time()
        with run(exe, args=["-l", str(log), option], directory=d) as clients:
            send_sample(clients())
        end = time.time()
        text = log.read_text()
        check("[INF]" in text, "missing informational log record")
        match = re.search(r"\b\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d{6}\b", text)
        aligned = False
        if match:
            timestamp = datetime.strptime(match[0], "%Y/%m/%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
            aligned = start - 1 <= timestamp.timestamp() <= end + 1
        return {"timestamp_present": bool(match), "utc_aligned": aligned}


def append_file(exe, short):
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        log = root / "fixture.log"
        log.write_text("local fixture before startup\n")
        for i in range(2):
            args = ["-l", str(log), "-V"] if short else []
            config = None if short else f'logfile: "{log}"\ntrace: true\n'
            with run(exe, args=args, config=config, directory=d) as clients:
                same(clients().flush(publish(f"append.message{i}", BODY)), [])
        text = log.read_text()
        return {"prior_contents": text.startswith("local fixture before startup\n"),
                "first_lifetime": "append.message0" in text,
                "second_lifetime": "append.message1" in text}


def rotate(exe, mode):
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        log = root / "fixture.log"
        cfg = f'logfile: "{log}"\ntrace: true\n'
        args = []
        if mode == "cli":
            args += ["--log_size_limit", "4096"]
        elif mode == "long":
            cfg += "logfile_size_limit: 4096\nlogfile_max_num: 3\n"
        else:
            cfg += "log_size_limit: 4096\nlog_max_num: 3\n"
        with run(exe, args=args, config=cfg, directory=d) as clients:
            c = clients()
            same(c.flush(b"".join(publish("rotate.message", f"record-{i:03}:".encode() + b"a" * 256)
                                   for i in range(100))), [])
        files = sorted(root.glob("fixture.log*"))
        check(log in files, "missing active logfile")
        text = "\n".join(p.read_text() for p in files)
        evidence = {"rotated": len(files) > 1, "first_present": "record-000:" in text,
                    "latest_present": "record-099:" in text}
        if mode != "cli":
            evidence["total_including_active"] = len(files)
        return evidence


def udp_logger(exe, mode):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as collector:
        collector.bind((LOCAL, 0))
        port = collector.getsockname()[1]
        target = f"udp://{LOCAL}:{port}"
        args = [mode, target] if mode.startswith("-") else []
        cfg = None if args else f'remote_syslog: "{target}"\n'
        with run(exe, args=args, config=cfg) as clients:
            send_sample(clients())
            end = time.monotonic() + TIMEOUT
            while time.monotonic() < end:
                collector.settimeout(max(0.001, end - time.monotonic()))
                data, addr = collector.recvfrom(8192)
                same(addr[0], LOCAL)
                if b"Server is ready" in data:
                    return {"ready": True, "has_facility_priority": bool(re.match(rb"^<\d+>", data))}
        raise AssertionError("local UDP collector did not receive the server readiness notification")


def cases(material):
    tests = {}

    def add(name, fn, *args):
        def check_one(exe):
            return fn(exe, *args)
        check_one.paired = False
        check(name not in tests, f"duplicate fixture {name}")
        tests[name] = check_one

    for flag in ("-ms", "--https_port", "https", "https_port"):
        group = "cli" if flag.startswith("-") else "config"
        add(f"secure_monitor.{group}_{flag.lstrip('-')}", secure_monitor, flag, material)
    for source in ("cli", "config"):
        for label, host in (("ip", LOCAL), ("hostname", "localhost")):
            add(f"advertise.{source}_{label}", advertise, source, host)
    for key, args, cfg in [
        ("default", [], None), ("debug", ["-D"], None),
        ("trace", ["-V"], None), ("verbose", ["-VV"], None),
        ("combined", ["-DV"], None), ("combined_verbose", ["-DVV"], None),
        ("long_flags", ["--trace", "--debug"], None),
        ("bounded_cli", ["-V", "--max_traced_msg_len", "8"], None),
        ("bounded_config", [], "trace: true\nmax_traced_msg_len: 8\n"),
        ("headers_only", [], "trace_headers: true\n"),
        ("verbose_config", [], "trace_verbose: true\n"),
        ("cli_overrides_config", ["-D=false", "-V=false"], "trace: true\ndebug: true\n"),
    ]:
        add("logging." + key, trace, args, cfg)
    for key, flag in (("no_time_short", "-T=false"), ("no_time_long", "--logtime=false"),
                      ("utc", "--logtime_utc")):
        add("logging." + key, timestamps, flag)
    add("logging.append_cli", append_file, True)
    add("logging.append_config", append_file, False)
    for key in ("cli", "long", "short"):
        add("logging.rotation_" + key, rotate, key)
    for key, flag in (("short", "-r"), ("long", "--remote_syslog"), ("config", "remote_syslog")):
        add("logging.udp_" + key, udp_logger, flag)
    return tests


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    mode.add_argument("--list", action="store_true")
    p.add_argument("--report", type=Path)
    p.add_argument("--suite", default="all", help="comma-separated suite or test names")
    args = p.parse_args()
    output = args.report
    oracle = args.go.resolve()
    candidate = args.rust.resolve() if args.rust else None
    names = set(cases(None))
    choices = set(args.suite.split(","))
    legal = names | {name.split(".")[0] for name in names} | {"all"}
    if not choices <= legal:
        p.error(f"unknown selectors: {sorted(choices - legal)}")
    selected = {name for name in names if choices & {"all", name.split(".")[0], name}}
    if not selected:
        p.error("no tests selected")
    if args.list:
        print("\n".join(sorted(selected)))
        raise SystemExit(0)
    for path in (oracle, candidate):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            p.error(f"executable not found: {path}")
    if output and output.resolve() in (oracle, candidate):
        p.error("report and executables must differ")
    with tempfile.TemporaryDirectory() as tmp, certificate() as cert:
        if candidate:
            saved = Path(tmp) / candidate.name
            shutil.copyfile(candidate, saved)
            saved.chmod(0o700)
            candidate = saved
        args.report = Path(tmp) / "live-options.json"
        probes = {key: fn for key, fn in cases(cert).items() if key in selected}
        code = compare(p, args, probes, oracle, candidate)
        report = json.loads(args.report.read_text())
        report["live_options_sha256"] = digest(Path(__file__))
        if output:
            output.write_text(json.dumps(report, indent=2) + "\n")
        raise SystemExit(code)
