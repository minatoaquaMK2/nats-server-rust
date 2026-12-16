#!/usr/bin/env python3
"""One accepted invocation for every registered CLI name, not full option behavior."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

from config_surface import examples, config_fixture
from fetch_oracle import HERE
from ops_cases import command
from parity import compare, digest
from transport_cases import certificate
from wire import LOCAL, check, ports, run, same


def reload_fixture(exe, arg):
    """The only signal target is the child launched inside this very fixture."""
    with run(exe, config="max_payload: 2048\n") as clients:
        original = clients()
        same(original.info["max_payload"], 2048)
        (clients.root / "parity.conf").write_text("max_payload: 4096\n")
        check(clients.process.poll() is None, "child not running")
        pid = clients.process.pid
        check(pid > 1, "not an owned child")
        rc, out, err = command(exe, arg, f"reload={pid}")
        same(rc, 0, "reload command " + (out + err)[:160])
        end = time.monotonic() + 2
        while time.monotonic() < end:
            with clients() as fresh:
                if fresh.info["max_payload"] == 4096:
                    same(original.flush(), [])
                    return {"mode": "owned-child-reload", "new_max_payload": 4096, "existing": "alive"}
            time.sleep(0.03)
        raise TimeoutError("reload command returned without reloading the child")


def flag(key):
    short = {"sl", "js", "sd", "ms", "DV", "DVV", "VV"}
    return ("-" if len(key) == 1 or key in short else "--") + key


def exercise(exe, name, pem):
    arg = flag(name)
    if name in ("sl", "signal"):
        return reload_fixture(exe, arg)
    if name in ("h", "help", "help_tls", "version", "v"):
        code, out, err = command(exe, arg)
        text = out + err
        same(code, 0, text[:100])
        if name in ("v", "version"):
            check(re.search(r"\d+\.\d+\.\d+", text), "version banner")
        elif name == "help_tls":
            check("TLS" in text and len(text) > 60, "TLS help")
        else:
            check("Usage:" in text and "--config" in text, "general help")
        return {"mode": "banner", "stdout": bool(out), "stderr": bool(err)}
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        cfg = root / "local.conf"
        port, monitor, route, peer = ports(4)
        cfg.write_text(f'host: "{LOCAL}"\nport: {port}\n')
        values = {
            "port": str(port), "p": str(port), "name": "local", "n": "local", "server_name": "local",
            "addr": LOCAL, "a": LOCAL, "net": LOCAL, "client_advertise": f"{LOCAL}:{port}",
            "user": "example", "pass": "local-fixture", "auth": "example-token",
            "m": str(monitor), "http_port": str(monitor), "ms": str(monitor), "https_port": str(monitor),
            "P": "run.pid", "pid": "run.pid", "ports_file_dir": d, "l": "check.log", "log": "check.log",
            "log_size_limit": "1048576", "r": f"udp://{LOCAL}:{peer}", "remote_syslog": f"udp://{LOCAL}:{peer}",
            "profile": str(monitor), "routes": f"nats-route://{LOCAL}:{peer}", "cluster": f"nats://{LOCAL}:{route}",
            "cluster_listen": f"nats://{LOCAL}:{route}", "cluster_advertise": f"{LOCAL}:{route}",
            "connect_retries": "2", "cluster_name": "local", "max_traced_msg_len": "128",
            "sd": "store", "store_dir": "store", "test_reload": str(cfg),
            "tlscert": str(pem / "server.crt"), "tlskey": str(pem / "server.key"),
            "tlscacert": str(pem / "server.crt"),
        }
        args = ["-t", arg if name in ("c", "config") else "-c", str(cfg)]
        if name not in ("t", "c", "config"):
            if name in ("syslog", "s"):
                # Parse boolean syntax without creating system log output.
                args.append(arg + "=false")
            else:
                args.append(arg)
                if name in values:
                    args.append(values[name])
        if name in ("tls", "tlscert", "tlskey", "tlscacert", "tlsverify", "ms", "https_port"):
            for pair in ("tlscert", "tlskey"):
                if pair != name:
                    args += [flag(pair), values[pair]]
            if name == "tlsverify":
                args += ["--tlscacert", values["tlscacert"]]
        if name in ("routes", "cluster_advertise", "connect_retries", "no_advertise", "cluster_name"):
            args += ["--cluster", values["cluster"]]
        if name == "pass":
            args += ["--user", values["user"]]
        if name == "user":
            args += ["--pass", values["pass"]]
        code, out, err = command(exe, *args, directory=d)
        text = out + err
        same(code, 0, f"{arg}: {text[:180]}")
        phrase = "can be reloaded" if "can be reloaded" in text else "is valid"
        check(phrase in text, f"missing validation confirmation for {arg}: {text[:180]}")
        return {"mode": "config-validation", "confirmation": phrase}


def fixture(name, pem):
    def wrapped(exe):
        return exercise(exe, name, pem)
    wrapped.paired = False
    return wrapped


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    p.add_argument("--report", type=Path)
    p.add_argument("--surface", choices=("cli", "config", "both"), default="both")
    args = p.parse_args()
    target = args.rust.resolve() if args.rust else None
    oracle = args.go.resolve()
    save = args.report
    for path in (oracle, target):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            p.error(f"executable not found: {path}")
    if save and save.resolve() in (oracle, target):
        p.error("report and executables must differ")
    index = json.loads((HERE / "inventory.json").read_text())
    names = [r["name"] for r in index["cli_registrations"]]
    configs = examples(index)
    same(len(set(names)), 65, "expected all registered aliases in the pinned release")
    with tempfile.TemporaryDirectory() as d, certificate() as (pem, _, __):
        tests = {}
        if args.surface in ("cli", "both"):
            tests.update({"options." + name: fixture(name, Path(pem)) for name in names})
        if args.surface in ("config", "both"):
            tests.update({"settings." + name: config_fixture(name, cfg, Path(pem))
                          for name, cfg in configs.items()})
        if target:
            copied = Path(d) / target.name
            shutil.copyfile(target, copied)
            copied.chmod(0o700)
            target = copied
        args.report = Path(d) / "option-report.json"
        rc = compare(p, args, tests, oracle, target)
        report = json.loads(args.report.read_text())
        report["option_surface_sha256"] = digest(Path(__file__))
        report["config_surface_sha256"] = digest(HERE / "config_surface.py")
        report["inventory_sha256"] = digest(HERE / "inventory.json")
        if args.surface in ("config", "both"):
            report["neutral_examples"] = sorted(n for n, fixture in configs.items() if fixture["neutral_fixture"])
        if save:
            save.write_text(json.dumps(report, indent=2) + "\n")
        raise SystemExit(rc)
