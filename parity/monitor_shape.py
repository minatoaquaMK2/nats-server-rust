#!/usr/bin/env python3
"""Compare the field paths and JSON types of selected live monitoring responses."""
from __future__ import annotations

import argparse
from collections import defaultdict
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import shutil
import tempfile

from fetch_oracle import COMMIT, HERE
from js_cases import ARGS, acked, commit, create, delivery, durable, fetch, put
from parity import compare, digest
from wire import LOCAL, TIMEOUT, Message as M, check, publish, run, same


QUERIES = {
    "/varz": "",
    "/connz": "?cid={cid}&subs=detail",
    "/routez": "",
    "/gatewayz": "",
    "/leafz": "",
    "/subsz": "?subs=1&test=trial.a",
    "/subscriptionsz": "?subs=1&test=trial.a",
    "/accountz": "?acc=%24G",
    "/accstatz": "",
    "/jsz": "?accounts=true&streams=true&consumers=true&config=true",
    "/healthz": "",
    "/ipqueuesz": "",
    "/raftz": "",
}
EXCLUDED = {"/", "/stacksz", "/debug/vars"}


def shape(value):
    """JSON Pointer escapes for property names; * represents any array element."""
    fields = defaultdict(set)

    def visit(x, path):
        name = {dict: "object", list: "array", int: "number", float: "number", str: "string",
                bool: "boolean", type(None): "null"}[type(x)]
        fields[path].add(name)
        if isinstance(x, dict):
            for key, val in x.items():
                name = key.replace("~", "~0").replace("/", "~1")
                visit(val, f"{path}/{name}")
        elif isinstance(x, list):
            for item in x:
                visit(item, path + "/*")

    visit(value, "")
    return {path: sorted(types) for path, types in sorted(fields.items())}


def observe_path(exe, path):
    with run(exe, args=ARGS, monitor=True) as clients:
        c = clients(no_responders=True)
        create(c, storage="file")
        durable(c)
        put(c, 1)
        put(c, 2)
        first = fetch(c)
        delivery(first, pending=1)
        commit(c, first)
        acked(c, 1, 1)
        packets = b"SUB trial.a sid\r\nSUB trial.> group q\r\nUNSUB q 3\r\n" + publish("trial.a", b"hello")
        same(sorted(c.flush(packets)), [M("trial.a", sid, body=b"hello") for sid in ("q", "sid")])
        uri = path + QUERIES[path].format(cid=c.info["client_id"])
        session = HTTPConnection(LOCAL, clients.http_port, timeout=TIMEOUT)
        try:
            session.request("GET", uri)
            response = session.getresponse()
            header = response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
            body = response.read()
            same(response.status, 404 if path == "/raftz" else 200, path + " status")
            if path == "/raftz":
                # No quorum deployment here: a generic unknown URL is not an implementation.
                same(body.strip() == b"No Raft nodes registered", True, "specific no-Raft response")
                return {"status": response.status, "media_type": header, "no_raft_nodes": True, "fields": {}}
            data = json.loads(body)
            check(isinstance(data, dict), "monitor must return a JSON object")
            if "server_id" in data:
                same(data["server_id"] == c.info["server_id"], True, "monitor belongs to test server")
            return {"status": response.status, "media_type": header, "fields": shape(data)}
        finally:
            session.close()


def scenario(path, samples):
    def check_path(exe):
        first = observe_path(exe, path)
        for _ in range(1, samples):
            current = observe_path(exe, path)
            if first != current:
                a, b = first["fields"], current["fields"]
                unstable = [k for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)]
                raise AssertionError(f"unstable response media, status or field paths: {unstable[:12]}")
        return first
    check_path.paired = False
    return check_path


def differences(data):
    result = {}
    for name, row in data["cases"].items():
        if row["verdict"] not in ("MATCH", "DIFFERENT"):
            result[name] = {"verdict": row["verdict"]}
            continue
        ref, got = [row[k]["observed"] for k in ("reference", "candidate")]
        a, b = ref["fields"], got["fields"]
        result[name] = {
            "verdict": row["verdict"],
            "media_type": [ref["media_type"], got["media_type"]],
            "missing": sorted(set(a) - set(b)),
            "extra": sorted(set(b) - set(a)),
            "types": {k: [a[k], b[k]] for k in sorted(set(a) & set(b)) if a[k] != b[k]},
        }
    return result


def render(data, anchors):
    q = chr(96)
    lines = ["# Selected monitoring response shapes", "",
             "Candidate SHA-256: " + q + data["rust_sha256"] + q + ".",
             f'Independent process pairs per path: {data["samples"]}. '
             "Identical field shapes do not prove identical counters, filtering, or runtime semantics. "
             "See [reproduction and limits](MONITOR_SHAPE.md).", "",
             "| Path | Result | Missing paths | Extra paths | Changed types |",
             "|---|---|---:|---:|---:|"]
    detail = []
    for name, row in data["shape_comparison"].items():
        path = "/" + name.split(".")[1]
        link = f"https://github.com/nats-io/nats-server/blob/{COMMIT}/server/server.go#L{anchors[path]}"
        prefix = f"| [{q}{path}{q}]({link}) | " + row["verdict"]
        if "missing" not in row:
            lines.append(prefix + " | n/a | n/a | n/a |")
            side = "reference" if row["verdict"] == "ORACLE_ERROR" else "candidate"
            reason = data["cases"][name][side]["error"].splitlines()[0]
            detail += ["", "### " + path, "", q + reason + q]
            continue
        lines.append(prefix + f' | {len(row["missing"])} | {len(row["extra"])} | {len(row["types"])} |')
        if row["verdict"] == "MATCH":
            continue
        detail += ["", "### " + path, ""]
        if row["media_type"][0] != row["media_type"][1]:
            detail.append("Media type: " + " → ".join(row["media_type"]) + ".")
        for key in ("missing", "extra"):
            if row[key]:
                detail += ["- " + key.capitalize() + ": " + ", ".join(q + field + q for field in row[key])]
        for field, values in row["types"].items():
            detail.append("- " + q + field + q + ": " + " → ".join("/".join(v) for v in values))
    return "\n".join(lines + detail) + "\n"


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    p.add_argument("--report", type=Path)
    p.add_argument("--markdown", type=Path)
    p.add_argument("--samples", type=int, default=2, choices=range(1, 6))
    args = p.parse_args()
    oracle = args.go.resolve()
    target = args.rust.resolve() if args.rust else None
    out = args.report
    if args.markdown and not target:
        p.error("differential report required for Markdown")
    for path in (oracle, target):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            p.error(f"executable not found: {path}")
    outputs = set()
    for path in (out, args.markdown):
        if path and (path.resolve() in (oracle, target) or path.resolve() in outputs):
            p.error("all reports and executables must have different paths")
        if path:
            outputs.add(path.resolve())
    source = HERE / "inventory.json"
    inventory = json.loads(source.read_text())
    same(inventory["reference"]["commit"], COMMIT)
    anchors = {r["path"]: r["line"] for r in inventory["monitor_routes"]}
    same(set(anchors), set(QUERIES) | EXCLUDED)
    tests = {"shape." + path[1:]: scenario(path, args.samples) for path in QUERIES}
    with tempfile.TemporaryDirectory() as tmp:
        if target:
            frozen = Path(tmp) / target.name
            shutil.copyfile(target, frozen)
            frozen.chmod(0o700)
            target = frozen
        args.report = Path(tmp) / "monitor-shape.json"
        result = compare(p, args, tests, oracle, target)
        data = json.loads(args.report.read_text())
        data["monitor_shape_sha256"] = digest(Path(__file__))
        data["inventory_sha256"] = digest(source)
        data["samples"] = args.samples
        data["queries"] = QUERIES
        data["excluded"] = sorted(EXCLUDED)
        if target:
            data["shape_comparison"] = differences(data)
        if out:
            out.write_text(json.dumps(data, indent=2) + "\n")
        if args.markdown:
            args.markdown.write_text(render(data, anchors))
        raise SystemExit(result)
