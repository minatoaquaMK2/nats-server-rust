"""Optional independent check: replace one route endpoint with a different initial pool size.

This is a cold process restart, NOT a configuration reload. Run from an applied
project root with --go, --rust, --parity and --tests pointing to the corresponding paths.
"""
from __future__ import annotations
import argparse
from contextlib import ExitStack
from itertools import permutations
import json
from pathlib import Path
import sys


def run_order(order, binaries):
    a_port, b_port, b_client, *a_clients = wire.ports(6)

    def start(stack, index, client):
        name = "AB"[index]
        conf = fixture.config(name, b_port if index else a_port, a_port if index else None)
        srv = stack.enter_context(wire.run(binaries[order[index]], config=conf,
                                           monitor=True, client_port=client))
        clients = {}
        for account in fixture.ACCOUNTS:
            c = srv(user="u" + account, **{"pass": "local" + account})
            wire.same(c.flush(f"SUB inbound{name}.> route\r\n".encode()), [])
            clients[account] = c
        return srv, clients

    with ExitStack() as active:
        b = None
        a_ids = set()
        total = 0
        counts = []
        fixture.WIDTHS["B"] = 3
        for width, client in zip((2, 4, 1), a_clients):
            fixture.WIDTHS["A"] = width
            with ExitStack() as once:
                a = start(once, 0, client)
                a_ids.add(a[1]["A"].info["server_id"])
                if b is None:
                    b = start(active, 1, b_client)
                fixture.converge([a, b], "new-generation")
                counts.append(fixture.routez(b[0])["num_routes"])
                for (_, sender), (_, receiver) in permutations([a, b], 2):
                    for account in fixture.ACCOUNTS:
                        dest = receiver[account]
                        total += len(reach(sender[account], dest, "inbound" + dest.info["server_name"]))
                        for other, reader in receiver.items():
                            if other != account:
                                wire.same(reader.flush(), [], "cross-account delivery")
                fixture.converge([a, b], "after-round")
            fixture.converge([b], "server-outage")
        wire.same(len(a_ids), 3)
        wire.same(counts, [5, 6, 5])
        wire.same(total, 192)
        return dict(order=order, listener_widths=[2, 4, 1], dialer_width=3,
                    physical_routes=counts, ordered_payloads=total,
                    listener_generations=len(a_ids), dialer_subscriptions_retained=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parity", type=Path, default=Path("parity"))
    parser.add_argument("--tests", type=Path, default=Path("crates/nats-rust-routes/tests"))
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    args = parser.parse_args()
    sys.path[:0] = [str(args.parity.resolve()), str(args.tests.resolve())]
    import pool_mesh as fixture
    import wire
    from topology_cases import reach
    fixture.same = wire.same
    paths = {"G": args.go.resolve(strict=True), "R": args.rust.resolve(strict=True)}
    for order in ["GG", "GR", "RG", "RR"]:
        print(json.dumps(run_order(order, paths)), flush=True)
