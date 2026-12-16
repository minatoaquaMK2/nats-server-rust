"""Three/four-process uncompressed, pooled route discovery checks."""
from __future__ import annotations
from collections import Counter, defaultdict
from contextlib import ExitStack
from itertools import permutations, product
from pathlib import Path
import argparse
import http.client
import json
import sys
import time

# Pool size 3: A -> 0, C -> 1, G -> 2. P is pinned, $SYS is dedicated.
ACCOUNTS = "ACGP"
WIDTHS = dict.fromkeys("ABCD", 3)


def config(name, port, seed=None):
    routes = f'routes: ["nats-route://127.0.0.1:{seed}"]' if seed else ""
    users = "\n".join(f'  {a} {{users: [{{user: "u{a}", password: "local{a}"}}]}}'
                      for a in ACCOUNTS)
    return f'''server_name: {name}
accounts {{
{users}
}}
cluster {{
    name: POOLMESH
    listen: "127.0.0.1:{port}"
    pool_size: {WIDTHS[name]}
    accounts: ["P"]
    compression: off
    {routes}
}}
'''


def routez(server):
    connection = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=3)
    try:
        connection.request("GET", "/routez")
        response = connection.getresponse()
        same(response.status, 200, "route monitor")
        return json.loads(response.read())
    finally:
        connection.close()


def converge(peers, phase):
    ids = {readers["A"].info["server_id"]: readers["A"].info["server_name"]
           for _, readers in peers}
    same(len(ids), len(peers), "distinct remote IDs")
    urls = sorted(f"127.0.0.1:{server.port}" for server, _ in peers)
    stop = time.monotonic() + 12
    while True:
        misses = []
        for server, readers in peers:
            state = routez(server)
            name = state["server_name"]
            expected = Counter({n: max(WIDTHS[n], WIDTHS[name]) + 2 for n in ids.values() if n != name})
            observed = Counter()
            physical = defaultdict(list)
            for row in state.get("routes") or []:
                other = ids.get(row["remote_id"], "stale")
                observed[other] += 1
                physical[other].append(row.get("account", ""))
                if other != "stale":
                    same(row["is_configured"], other == "A", "configured route")
            for client in readers.values():
                same(client.flush(), [], "duplicate traffic")
            if (observed != expected or any(sorted(physical[n]) != [""] * (width - 2) + ["$SYS", "P"]
                                            for n, width in expected.items()) or any(
                    sorted(client.info.get("connect_urls", [])) != urls for client in readers.values())):
                misses.append((name, dict(physical), sorted(readers["A"].info.get("connect_urls", []))))
        if not misses:
            return
        if time.monotonic() >= stop:
            raise AssertionError(f"{phase}: incomplete pool mesh: {misses}")
        time.sleep(0.025)


def test_order(order, binaries):
    size = len(order)
    reserved = ports(2 * size + 1)

    def start(stack, index, new=False):
        name = chr(65 + index)
        config_text = config(name, reserved[index], reserved[0] if index else None)
        listener = stack.enter_context(run(binaries[order[index]], monitor=True, config=config_text,
                                          client_port=reserved[-1] if new else reserved[index + size]))
        sessions = {}
        for account in ACCOUNTS:
            client = listener(user="u" + account, **{"pass": "local" + account})
            same(client.flush(f"SUB inbound{name}.> route\r\n".encode()), [])
            sessions[account] = client
        return listener, sessions

    def exchange(nodes):
        count = 0
        for (_, origin), (_, destination) in permutations(nodes, 2):
            for account in ACCOUNTS:
                receiver = destination[account]
                count += len(reach(origin[account], receiver, "inbound" + receiver.info["server_name"]))
                for other, client in destination.items():
                    if other != account:
                        same(client.flush(), [], "cross-account traffic")
        return count

    with ExitStack() as stack:
        scopes = [stack.enter_context(ExitStack()) for _ in order]
        nodes = []
        for i, scope in enumerate(scopes):
            nodes.append(start(scope, i))
            if i:
                converge(nodes, f"discovery {i}")
        total = exchange(nodes)
        dead = 0 if size == 3 else 1
        scopes[dead].close()
        kept = nodes[:dead] + nodes[dead + 1:]
        converge(kept, "outage")
        total += exchange(kept)
        replacement = start(stack, dead, True)
        check(replacement[1]["A"].info["server_id"] != nodes[dead][1]["A"].info["server_id"],
              "replacement reused ID")
        nodes[dead] = replacement
        converge(nodes, "replacement")
        total += exchange(nodes)
        converge(nodes, "after traffic")
    names = "ABCD"[:size]
    widths = [WIDTHS[n] for n in names]
    counts = {n: sum(max(WIDTHS[n], WIDTHS[m]) + 2 for m in names if n != m) for n in names}
    row = dict(order=order, replaced=chr(65 + dead), widths=widths, physical_per_server=counts,
               ordered_payloads=total, account_isolation=True, live_urls=True)
    if len(set(widths)) == 1:
        row.update(pool_size=widths[0], physical_per_peer=widths[0] + 2)
    print(json.dumps(row), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parity", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--orders")
    parser.add_argument("--four", action="store_true")
    parser.add_argument("--mixed-widths", action="store_true")
    args = parser.parse_args()
    if args.mixed_widths:
        WIDTHS = dict(zip("ABCD", [3, 2, 4, 1]))
    sys.path.insert(0, str(args.parity.resolve()))
    from wire import run, same, check, ports
    from topology_cases import reach
    binaries = {"G": args.go.resolve(strict=True), "R": args.rust.resolve(strict=True)}
    orders = args.orders.split(",") if args.orders else [
        "".join(case) for case in product("GR", repeat=4 if args.four else 3)]
    for order in orders:
        if len(order) not in (3, 4) or not set(order) <= set(binaries):
            parser.error(f"invalid order {order}")
        test_order(order, binaries)
