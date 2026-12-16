"""Strict physical route pool gate, distinct from legacy unpooled tests.

Exit 0 only if all Rust-only and mixed iterations agree with the Go/Go control.
Exit 1 and record UNSUPPORTED when native validation rejects the template.
No external hosts. Each named account and password is synthetic, test-only.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import hashlib
import http.client
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

NAMES = "ABCEGP"
POOL_SIZE = 3
SYSTEM = True


def configuration(name, route_port, pinned, seed=None, size=None):
    size = POOL_SIZE if size is None else size
    pool = f"pool_size: {size}" if size else ""
    template = "\n".join(
        f'  {a} {{users: [{{user: "client{a}", password: "fixture{a}"}}]}}' for a in NAMES)
    account_route = 'accounts: ["P"]' if pinned else ""
    urls = f'routes: ["nats-route://127.0.0.1:{seed}"]' if seed else ""
    system = '' if SYSTEM else 'no_sys_acc: true'
    return f'''server_name: {name}
{system}
accounts {{
{template}
}}
cluster {{
    listen: "127.0.0.1:{route_port}"
    name: ROUTEPOOL
    {pool}
    compression: off
    {account_route}
    {urls}
}}
'''


def fnv_index(account, width):
    h = 2166136261
    for byte in account.encode():
        h = ((h ^ byte) * 16777619) & 0xFFFFFFFF
    return h % width


def accepts(binary, pinned):
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "route-pool.conf"
        config.write_text(configuration("candidate", ports(1)[0], pinned))
        result = subprocess.run([str(binary), "-t", "-c", str(config)], cwd=tmp,
                                capture_output=True, timeout=4)
    if result.returncode == 0:
        return None
    # Do not include temp paths, fixture identities, or arbitrary server output.
    if result.returncode < 0:
        raise AssertionError("server terminated by signal during config validation")
    return {"check": "configuration validation", "code": result.returncode}


def routez(server):
    connection = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=2)
    try:
        connection.request("GET", "/routez")
        response = connection.getresponse()
        same(response.status, 200, "route monitor")
        return json.loads(response.read())
    finally:
        connection.close()


def wait_ready(server, pinned, width, system):
    expected = [""] * width + (["$SYS"] if system else []) + (["P"] if pinned else [])
    stop = time.monotonic() + 5
    while time.monotonic() < stop:
        report = routez(server)
        rows = report.get("routes") or []
        names = sorted(row.get("account", "") for row in rows)
        if names == sorted(expected) and len({row["remote_id"] for row in rows}) == 1:
            same(report["num_routes"], len(expected))
            return
        time.sleep(0.025)
    raise AssertionError(f"missing physical routes: {names}, expected {expected}")


def counters(server, field):
    return {row["rid"]: (row[field], row.get("account", ""))
            for row in routez(server)["routes"] if row.get("account") != "$SYS"}


def used_route(before, after, count, account):
    same(set(before), set(after), "route IDs changed")
    diff = {rid: row[0] - before[rid][0] for rid, row in after.items() if row[0] != before[rid][0]}
    same(list(diff.values()), [count], "one physical route per account batch")
    rid = next(iter(diff))
    same(after[rid][1], account, "wrong physical route type")
    return rid


def direction(sender, receiver, pinned, phase, receiver_width):
    accounts = {}
    topic = f"shared.{phase}"
    stop_after = 8
    for name in NAMES:
        arguments = {"user": "client" + name, "pass": "fixture" + name}
        a, b = sender(**arguments), receiver(**arguments)
        same(b.flush(f"SUB {topic} seen\r\n".encode()), [])
        accounts[name] = (a, b)
        # Cross the interest barrier before taking the initial counter snapshot.
        stop = time.monotonic() + 3
        while time.monotonic() < stop:
            same(a.flush(publish(topic, b"marker")), [])
            time.sleep(0.015)
            seen = b.flush()
            if seen:
                same(seen, [Message(topic, "seen", body=b"marker")] * len(seen))
                break
        else:
            raise AssertionError("interest propagation timeout")
    outbound, inbound = {}, {}
    for name, (a, b) in accounts.items():
        sent = counters(sender, "out_msgs")
        received = counters(receiver, "in_msgs")
        bodies = [name.encode() + bytes([n]) + b"\x00\xff" for n in range(stop_after)]
        headers = [b"NATS/1.0\r\nMode: pool\r\n\r\n" if n % 2 else b"" for n in range(stop_after)]
        same(a.flush(b"".join(publish(topic, body, header=header) for body, header in zip(bodies, headers))), [])
        for body, header in zip(bodies, headers):
            same(b.event(), Message(topic, "seen", body=body, header=header))
        for reader in accounts.values():
            same(reader[1].flush(), [], "account leaked or duplicate delivery")
        dedicated = "P" if pinned and name == "P" else ""
        outbound[name] = used_route(sent, counters(sender, "out_msgs"), stop_after, dedicated)
        inbound[name] = used_route(received, counters(receiver, "in_msgs"), stop_after, dedicated)
    # /routez exposes RIDs, not the numeric pool index. Compare equivalence
    # classes, not an invented index derived from the monitor iteration order.
    expected = {a: ("pinned" if pinned and a == "P" else fnv_index(a, receiver_width)) for a in NAMES}
    for first in NAMES:
        for second in NAMES:
            for actual in [outbound, inbound]:
                same(actual[first] == actual[second], expected[first] == expected[second],
                     "FNV routing classes")
    return expected


def probe(left, right, pinned, widths=None):
    width_a, width_b = widths or (POOL_SIZE, POOL_SIZE)
    # Zero in the fixture means omit pool_size entirely (default three).
    wa, wb = width_a or 3, width_b or 3
    legacy = -1 in [wa, wb]
    effective = 1 if legacy else max(wa, wb)
    pin = pinned and not legacy
    sys_lane = SYSTEM and not legacy
    first, second, p, q = ports(4)
    with ExitStack() as stack:
        a = stack.enter_context(run(left, monitor=True, client_port=p,
                                    config=configuration("WEST", first, pin, size=width_a)))
        b = stack.enter_context(run(right, monitor=True, client_port=q,
                                    config=configuration("EAST", second, pin, first, size=width_b)))
        wait_ready(a, pin, effective, sys_lane)
        wait_ready(b, pin, effective, sys_lane)
        # The receiver advertises interest on a socket chosen using its own
        # configured width; the sender must publish on that same socket.
        ab = direction(a, b, pin, "east", 1 if legacy else wb)
        ba = direction(b, a, pin, "west", 1 if legacy else wa)
        if wa == wb:
            same(ab, ba)
        return {"physical_routes": effective + int(sys_lane) + int(pin),
                "ordered_messages": len(NAMES) * 16, "account_isolation": True,
                "east_classes": ab, "west_classes": ba}


def widths(args, go, rust):
    cases = [(2, 3), (3, 2), (4, 2), (2, 4), (1, 3), (3, 1), (0, 0), (-1, 3), (3, -1)]
    rows = []
    for pair in cases:
        for pin in ([False] if -1 in pair else [False, True]):
            control = probe(go, go, pin, pair)
            row = {"widths": pair, "pin_P": pin, "passed_assignments": ["GG"], "oracle": control}
            for x, y, name in [(go, rust, "GR"), (rust, go, "RG"), (rust, rust, "RR")]:
                same(probe(x, y, pin, pair), control, "different pool sizes")
                row["passed_assignments"].append(name)
            print(json.dumps(row), flush=True)
            rows.append(row)
    command = ('python3 -B crates/nats-rust-routes/tests/route_pool.py --widths --parity parity '
               '--go "$NATS_GO_ORACLE" --rust target/debug/nats-server '
               '--report verification/route-pool-widths.json')
    if not SYSTEM:
        command = command.replace('widths.json', 'widths-no-system.json') + ' --without-system'
    report = {"command": command,
              "go_sha256": hashlib.sha256(go.read_bytes()).hexdigest(),
              "candidate_sha256": hashlib.sha256(rust.read_bytes()).hexdigest(),
              "scope": "Two isolated loopback servers. 0 denotes an absent pool_size, "
                       "-1 the explicit legacy link. This tests initial negotiation, "
                       "not live reload or changing account pins. G=Go, R=Rust, listener first.",
              "system_account": SYSTEM, "results": rows}
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parity", type=Path, required=True)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--sizes", nargs="+", type=int, default=[3], choices=range(1, 33))
    parser.add_argument("--without-system", action="store_true")
    parser.add_argument("--widths", action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, str(args.parity.resolve()))
    global run, same, publish, ports, Message
    from wire import run, same, publish, ports, Message
    g, r = args.go.resolve(strict=True), args.rust.resolve(strict=True)
    global POOL_SIZE, SYSTEM
    SYSTEM = not args.without_system
    if args.widths:
        return widths(args, g, r)
    rows = []
    for size in args.sizes:
        POOL_SIZE = size
        for pinned in [False, True]:
            same(accepts(g, pinned), None, "Go oracle rejected control")
            control = probe(g, g, pinned)
            row = {"pool_size": size, "system_route": SYSTEM, "pin_P": pinned, "oracle": control,
                   "passed_assignments": ["GG"]}
            rejection = accepts(r, pinned)
            if rejection:
                row.update(status="UNSUPPORTED", rust=rejection)
            else:
                for x, y, order in [(g, r, "GR"), (r, g, "RG"), (r, r, "RR")]:
                    same(probe(x, y, pinned), control, "strict pooling")
                    row["passed_assignments"].append(order)
                row.update(status="MATCH")
            rows.append(row)
            print(json.dumps(row), flush=True)
    command = ('python3 -B crates/nats-rust-routes/tests/route_pool.py --parity parity '
               '--go "$NATS_GO_ORACLE" --rust target/debug/nats-server '
               '--report verification/route-pool.json --sizes ' + ' '.join(map(str,args.sizes)))
    if not SYSTEM:
        command = command.replace('route-pool.json', 'route-pool-no-system.json') + ' --without-system'
    report = {"command": command,
              "go_sha256": hashlib.sha256(g.read_bytes()).hexdigest(),
              "candidate_sha256": hashlib.sha256(r.read_bytes()).hexdigest(),
              "scope": "Explicit equal-size pools over one trusted local pair with optional P pin. "
                       "Physical route counts and FNV-1a class equivalence via per-route counter deltas. "
                       "G=Go; R=Rust; first letter is the listener. No unpooled negotiation counts.",
              "results": rows}
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    return int(any(row["status"] != "MATCH" for row in rows))


if __name__ == "__main__":
    raise SystemExit(main())
