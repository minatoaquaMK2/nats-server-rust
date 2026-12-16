"""Cross-implementation cluster CLI checks on isolated loopback only."""
from __future__ import annotations

import argparse
import contextlib
import json
from pathlib import Path
import sys
import time


def check_pair(first, second, left_static, right_static, hidden):
    a, b, advertised_a, advertised_b = ports(4)
    left_url, right_url = f"127.0.0.1:{a}", f"127.0.0.1:{b}"
    left_client, right_client = f"127.0.0.1:{advertised_a}", f"127.0.0.1:{advertised_b}"
    left = ["--cluster", f"nats://{left_url}", "--cluster_advertise", left_url,
            "--client_advertise", left_client]
    right = ["--cluster_listen", f"nats://{right_url}", "--routes", f"nats-route://{left_url}",
             "--client_advertise", right_client, "--connect_retries", "2"]
    if left_static:
        left.extend(["--cluster_name", "LOCAL"])
    if right_static:
        right.extend(["--cluster_name", "LOCAL"])
    if hidden:
        (left if hidden == "left" else right).append("--no_advertise")
    with contextlib.ExitStack() as stack:
        accept = stack.enter_context(run(first, args=left))
        a1 = accept()
        same(a1.info["port"], advertised_a, "acceptor --client_advertise")
        same(a1.info.get("connect_urls", []), [], "discovery before peer connection")
        dial = stack.enter_context(run(second, args=right))
        b1 = dial()
        same(b1.info["port"], advertised_b, "dialer --client_advertise")
        same(a1.flush(b"SUB west.> route\r\n"), [])
        same(b1.flush(b"SUB east.> route\r\n"), [])
        reach(a1, b1, "east")
        reach(b1, a1, "west")
        urls = [] if hidden else sorted([left_client, right_client])
        # Inspect new clients after convergence; live connected INFO refresh is
        # checked separately by mesh.py with a named cluster.
        stop = time.monotonic() + 3
        while True:
            i, j = accept().info, dial().info
            if i.get("cluster") == j.get("cluster") and all(
                    sorted(row.get("connect_urls", [])) == urls for row in [i, j]):
                break
            if time.monotonic() >= stop:
                raise AssertionError("peer names or advertised URL sets did not converge")
            time.sleep(0.05)
        if left_static or right_static:
            same(i["cluster"], "LOCAL", "static cluster name should win")
        else:
            same(len(i["cluster"]), 22, "generated cluster name")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parity", type=Path, required=True)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--pairings", default="GG,RR,GR,RG")
    args = parser.parse_args()
    sys.path.insert(0, str(args.parity.resolve()))
    from wire import run, same, ports
    from topology_cases import reach
    binaries = {"G": args.go.resolve(strict=True), "R": args.rust.resolve(strict=True)}
    for order in args.pairings.split(","):
        if len(order) != 2 or not set(order) <= set(binaries):
            parser.error(f"unknown order {order}")
        for a, b, hidden in [(False, False, None), (True, False, None), (False, True, None),
                             (True, True, "left"), (True, True, "right")]:
            check_pair(binaries[order[0]], binaries[order[1]], a, b, hidden)
            print(json.dumps(dict(order=order, left_named=a, right_named=b,
                                  no_advertise=hidden, ordered_payloads=16)), flush=True)
