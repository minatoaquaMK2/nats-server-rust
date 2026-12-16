#!/usr/bin/env python3
"""Regenerate the pinned upstream surface inventory and test traceability."""
from __future__ import annotations

import argparse
import collections
import io
import json
from pathlib import Path
import re
import subprocess
import tarfile

from fetch_oracle import HERE, TAG_OBJECT, COMMIT, VERSION, ORACLE_SHA, ARCHIVE_SHA
from parity import CASES, harness_digest
from wire import same, check

URL = "https://github.com/nats-io/nats-server/blob/" + COMMIT + "/"

# Anchors include upstream implementations and related upstream tests; they do
# not imply those Go test functions were ported or executed.
GATES = [
    ("Core client protocol", ["core"], [
        "server/parser.go:parse", "server/client.go:processConnect", "server/client.go:processSub",
        "server/client.go:processInboundClientMsg", "test/proto_test.go:TestProtoBasics",
        "test/proto_test.go:TestQueueSub"],
     "Real TCP; negotiated INFO, null client options, partial writes, wildcard and queue fan-out, "
     "binary payloads, headers, echo, reply and no-responders.",
     "Full parser option matrix, delivery under backpressure, slow consumers, reconnect load."),
    ("Process and configuration", ["cli", "config"], [
        "server/opts.go:ConfigureOptions", "server/opts.go:processConfigFileLine",
        "server/reload.go:Reload", "server/reload_test.go:TestConfigReloadUnsupported"],
     "Selected CLI shape, config validation and digest, reload classification, live SIGHUP, "
     "include, flag precedence, subject mappings, PID/ports lifecycle.",
     "Unexercised flags and aliases, nested options, full reload matrix, platform services, log rotation."),
    ("Identity and account boundaries", ["auth", "accounts"], [
        "server/auth.go:checkAuthentication", "server/auth.go:isClientAuthorized",
        "server/opts.go:parseAccounts", "server/opts.go:parseAuthorization",
        "server/accounts_test.go:TestMultiAccountsIsolation"],
     "Synthetic user/token fixtures, required auth, subject permissions, account isolation and "
     "stream/service import routing.",
     "Operator/JWT resolver lifecycle, account limits, callouts, distributed revocation and service latency."),
    ("HTTP monitoring", ["monitor"], [
        "server/server.go:StartMonitoring", "server/monitor.go:HandleVarz",
        "server/monitor_test.go:TestMonitorVarzSubscriptionsResetProperly"],
     "Selected JSON fields for health, counters and subscriptions, and endpoint shapes on an idle node.",
     "Complete JSON schemas, sorted/query variants, profiler/runtime-specific output and live system events."),
    ("Alternate transports", ["transport", "mqtt"], [
        "server/opts.go:parseTLS", "server/websocket.go:startWebsocketServer",
        "server/mqtt.go:mqttParse", "server/websocket_test.go:TestWSPubSub",
        "server/mqtt_test.go:TestMQTTPublish"],
     "TLS after INFO and handshake-first; WebSocket and WSS upgrade plus binary traffic; "
     "MQTT 3.1.1 QoS 0/1/2 publication to NATS, subscription and retained delivery.",
     "TLS policy variants and rotation, compressed WebSockets, long-lived MQTT sessions, wills, MQTT clusters."),
    ("Server-to-server topology", ["topology", "mixed"], [
        "server/route.go:createRoute", "server/leafnode.go:createLeafNode",
        "server/gateway.go:createGateway", "server/routes_test.go:TestServerRoutesWithClients",
        "server/gateway_test.go:TestGatewayBasic"],
     "Two-way ordered HPUB over isolated route, leaf and gateway pairs, both native and "
     "Go listening or dialing the candidate.",
     "Route pools, compression, account pinning, mesh discovery, queue redistribution, reconnection storms."),
    ("JetStream API and delivery", ["js"], [
        "server/jetstream_api.go:jsStreamCreateRequest", "server/consumer.go:processNextMsgReq",
        "server/consumer.go:processAckMsg", "server/memstore.go:StoreMsg",
        "server/jetstream_test.go:TestJetStreamPubAck"],
     "Account info, stream lifecycle, overlap/errors, sequence expectations, deduplication, "
     "limits, purge, durable filters, pull and push, +ACK and -NAK.",
     "Every API variant and error, flow control, heartbeats, retention policies, mirrors/sources, "
     "republish, KV/object store workflows and advanced batching."),
    ("Local and cross-version storage", ["storage", "interop"], [
        "server/filestore.go:newFileStore", "server/filestore.go:StoreMsg",
        "server/filestore.go:LoadMsg", "server/filestore_test.go:TestFileStoreBasicWriteMsgsAndRestore"],
     "Clean process restart on the same directory; binary message data, next sequence and durable ACK "
     "floor, including Go-to-candidate and candidate-to-Go handoff.",
     "All block/index versions, encryption, compression, snapshots, crash recovery, disk-full behavior "
     "and larger migration histories."),
    ("Replication", ["replicas"], [
        "server/raft.go:startRaftNode", "server/jetstream_cluster.go:createRaftGroup",
        "server/jetstream_cluster_1_test.go:TestJetStreamClusterLeader", "server/raft_test.go:TestNRGSimple"],
     "Real three-replica file stream, confirmed current followers, stop the leader, elect a different "
     "leader, read the pre-handoff write and commit the next write.",
     "Mixed-version quorum, partitions, minority behavior, snapshot catch-up, placement and membership changes."),
    ("Embedding and portability", [], [
        "server/server.go:NewServer", "server/server.go:InProcessConn", "server/service.go:Run"],
     "None. These checks execute processes rather than testing an embedded library API.",
     "Go embedding API is not a Rust source-compatible interface. Define and test the library contract, "
     "platform adapters, resource and performance targets separately."),
]


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args])


def source(root):
    same(git(root, "rev-parse", f"refs/tags/v{VERSION}").decode().strip(), TAG_OBJECT, "annotated tag")
    same(git(root, "rev-parse", f"refs/tags/v{VERSION}^{{commit}}").decode().strip(), COMMIT, "peeled commit")
    data = git(root, "archive", "--format=tar", COMMIT, "*.go", "server/errors.json")
    lines = {}
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        for entry in tar:
            if entry.isfile():
                lines[entry.name] = tar.extractfile(entry).read().decode()
    return lines


def anchor(files, spec):
    name, symbol = spec.split(":")
    regex = re.compile(r"^func (?:\([^)]*\) )?" + re.escape(symbol) + r"\(")
    found = [i for i, line in enumerate(files[name].splitlines(), 1) if regex.match(line)]
    same(len(found), 1, spec)
    return {"file": name, "symbol": symbol, "line": found[0]}


def inventory(files):
    go = {}
    for path, content in sorted(files.items()):
        if path.endswith(".go"):
            test_file = path.endswith("_test.go")
            go[path] = {"lines": content.count("\n"), "test_file": test_file,
                        "test_declarations": len(re.findall(r"^func Test[A-Za-z0-9_]*\(", content, re.M))
                        if test_file else 0}
    flags = []
    keys = []
    inside = False
    for no, line in enumerate(files["server/opts.go"].splitlines(), 1):
        opt = re.match(r'^\s*fs\.(\w+Var|BoolFunc)\((?:&([^,]+), )?"([^"]+)"', line)
        if opt:
            kind, target, name = opt.groups()
            flags.append({"name": name, "kind": kind, "target": target, "line": no})
        if line.startswith("func (o *Options) processConfigFileLine("):
            inside = True
        elif line == "}":
            inside = False
        elif inside and line.startswith("\tcase "):
            aliases = re.findall(r'"([^"]+)"', line.split(":", 1)[0])
            check(aliases, f"no top-level names on line {no}")
            keys.append({"names": aliases, "line": no})
    monitor = []
    paths = {}
    for no, line in enumerate(files["server/server.go"].splitlines(), 1):
        path = re.match(r'^\s*(\w+Path)\s*=\s*"([^"]+)"', line)
        if path:
            paths[path[1]] = path[2]
        reg = re.match(r'^\s*mux\.Handle(?:Func)?\(s\.basePath\(([^)]+)\), (.+)\)$', line)
        if reg:
            location, handler = reg.groups()
            uri = location.strip('"') if location.startswith('"') else paths[location]
            monitor.append({"path": uri, "handler": handler, "line": no})
    constants, ordinary = {}, []
    for no, line in enumerate(files["server/jetstream_api.go"].splitlines(), 1):
        literal = re.match(r'^\s*(\w+)\s*=\s*"(\$JS\.API[^"]*)"', line)
        if literal:
            constants[literal[1]] = {"subject": literal[2], "line": no}
        entry = re.match(r'^\s*\{(JSApi\w+), s\.(js\w+Request)\},$', line)
        if entry:
            ordinary.append({"name": entry[1], "subject": constants[entry[1]]["subject"],
                             "handler": entry[2], "line": no})
    errors = json.loads(files["server/errors.json"])
    error_ids = [{"name": e["constant"], "code": e["code"], "err_code": e["error_code"]} for e in errors]
    gates = []
    classified = []
    for title, suites, locations, scope, remaining in GATES:
        checks = sorted(k for k in CASES if k.split(".")[0] in suites)
        classified.extend(checks)
        gates.append({"title": title, "suites": suites, "checks": checks,
                      "anchors": [anchor(files, x) for x in locations], "scope": scope,
                      "additional_evidence_needed": remaining})
    same(sorted(classified), sorted(CASES), "every local case belongs to exactly one phase")
    counts = {
        "non_test_go_files": sum(not v["test_file"] for v in go.values()),
        "non_test_go_lines": sum(v["lines"] for v in go.values() if not v["test_file"]),
        "go_test_files": sum(v["test_file"] for v in go.values()),
        "go_test_lines": sum(v["lines"] for v in go.values() if v["test_file"]),
        "go_test_declarations": sum(v["test_declarations"] for v in go.values()),
        "cli_registered_names": len(flags),
        "config_top_level_case_groups": len(keys),
        "config_top_level_names": sum(len(row["names"]) for row in keys),
        "monitor_registered_paths": len(monitor),
        "js_api_literal_constants": len(constants),
        "js_dispatch_pair_entries": len(ordinary),
        "js_error_entries": len(error_ids),
        "local_operational_probes": len(CASES),
    }
    return {"reference": {"tag": f"v{VERSION}", "tag_object": TAG_OBJECT, "commit": COMMIT,
                          "release_archive_sha256": ARCHIVE_SHA, "oracle_sha256": ORACLE_SHA},
            "counts": counts, "gates": gates, "go_files": go, "cli_registrations": flags,
            "config_top_level_cases": keys, "monitor_routes": monitor,
            "js_api_literal_constants": constants, "js_dispatch_pairs": ordinary, "js_error_ids": error_ids}


def validate(report):
    same(report["mode"], "differential", "oracle-only is not candidate evidence")
    same(report["commit"], COMMIT)
    same(report["oracle_sha256"], ORACLE_SHA)
    same(report["harness_sha256"], harness_digest(), "results are for a different harness")
    check(re.fullmatch(r"[a-f0-9]{64}", report["rust_sha256"]) and report["rust_sha256"] != ORACLE_SHA,
          "invalid candidate hash")
    same(sorted(report["cases"]), sorted(CASES), "a full run is required")
    for name, row in report["cases"].items():
        if "error" in row["reference"]:
            same(row["verdict"], "ORACLE_ERROR", name)
        elif "error" in row["candidate"]:
            same(row["verdict"], "CANDIDATE_ERROR", name)
        else:
            equal = row["reference"]["observed"] == row["candidate"]["observed"]
            same(row["verdict"], "MATCH" if equal else "DIFFERENT", name)
    same(dict(collections.Counter(v["verdict"] for v in report["cases"].values())), report["counts"])


def markdown(data, report=None):
    n = data["counts"]
    rows = [
        "# Upstream trace and release gates", "",
        f"Reference: [NATS Server v{VERSION}](https://github.com/nats-io/nats-server/releases/tag/v{VERSION}) · "
        f"[peeled commit {COMMIT[:12]}](https://github.com/nats-io/nats-server/tree/{COMMIT}).", "",
        "This is a named-probe inventory, **not a completion percentage**. A green row covers the listed "
        "observations, not the entire subsystem. A missing implementation, timeout or unexpected JSON field "
        "is a failed checkpoint. An invalid oracle makes a comparison inconclusive, never a pass.", "",
        f"- Source: {n['non_test_go_files']} non-test Go files ({n['non_test_go_lines']:,} lines), "
        f"{n['go_test_files']} test files ({n['go_test_lines']:,} lines) and "
        f"{n['go_test_declarations']:,} top-level `Test...` declarations. The count includes files "
        "with build constraints; no claim that these upstream tests ran against Rust.",
        f"- Options: {n['cli_registered_names']} registered CLI names including aliases; "
        f"{n['config_top_level_names']} top-level config names in {n['config_top_level_case_groups']} "
        "case groups. Nested options are outside this count.",
        f"- Monitoring: {n['monitor_registered_paths']} registered HTTP paths including root and aliases. "
        f"JetStream: {n['js_dispatch_pair_entries']} entries in the two ordinary dispatcher lists, "
        f"{n['js_api_literal_constants']} `$JS.API` literal constants (also prefixes, templates and aliases), "
        f"{n['js_error_entries']} entries in `server/errors.json`. Dispatcher lists exclude separately "
        "routed subjects; constants are **not** an endpoint count.",
        "- [Machine-readable inventory](inventory.json) contains per-file counts, exact names, line numbers, "
        "case IDs and related upstream test anchors.", "",
    ]
    if report is not None:
        validate(report)
        rows.extend(["## Executed snapshot", "", f"Candidate SHA-256: " + chr(96) + report["rust_sha256"] + chr(96),
                     "", " · ".join(f"{k}: {v}" for k, v in sorted(report["counts"].items())), ""])
    rows.extend(["## Operational gates", "",
                 "| Area | Probes | Result | What is observed | Additional evidence required |",
                 "|---|---:|---|---|---|"])
    for gate in data["gates"]:
        ids = gate["checks"]
        state = "Not run" if ids else "Not instrumented"
        if report is not None and ids:
            results = collections.Counter(report["cases"][k]["verdict"] for k in ids)
            state = f"{results['MATCH']} matched"
            if results["ORACLE_ERROR"]:
                state += f", {results['ORACLE_ERROR']} oracle error"
            if len(ids) > results["MATCH"] + results["ORACLE_ERROR"]:
                state += f", {len(ids)-results['MATCH']-results['ORACLE_ERROR']} failed"
        rows.append(f"| {gate['title']} | {len(ids)} | {state} | {gate['scope']} "
                    f"| {gate['additional_evidence_needed']} |")
    rows += ["", "## Source and probe map", ""]
    q = chr(96)
    for gate in data["gates"]:
        refs = [f"[{r['symbol']}]({URL}{r['file']}#L{r['line']})" for r in gate["anchors"]]
        rows.extend(["### " + gate["title"], "", ", ".join(refs), ""])
        if gate["checks"]:
            rows.extend([", ".join(q + name + q for name in gate["checks"]), ""])
        if report is not None:
            for name in gate["checks"]:
                verdict = report["cases"][name]["verdict"]
                if verdict != "MATCH":
                    rows.append(f"- {q}{name}{q}: {verdict}")
            rows.append("")
    return "\n".join(rows).rstrip() + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream", type=Path, default=HERE / "upstream")
    parser.add_argument("--json", type=Path, default=HERE / "inventory.json")
    parser.add_argument("--markdown", type=Path, default=HERE / "COVERAGE.md")
    parser.add_argument("--report", type=Path, help="annotate from a complete matching run")
    args = parser.parse_args()
    data = inventory(source(args.upstream))
    report = json.loads(args.report.read_text()) if args.report else None
    md = markdown(data, report)
    args.json.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
    args.markdown.write_text(md)
    print(json.dumps(data["counts"], indent=2))


if __name__ == "__main__":
    main()
