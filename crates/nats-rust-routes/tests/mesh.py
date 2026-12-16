"""Single-seed NATS route discovery with seed or spoke replacement.

Characters identify the seed and then each spoke in startup order.
Only the spokes are configured with a route, and only to the seed.
All NATS, route, and monitor listeners use ephemeral IPv4 loopback ports.
"""
from __future__ import annotations

import argparse
import contextlib
import http.client
import itertools
import json
from pathlib import Path
import sys
import time


def config(name, port, seed=None):
    routes = f'routes: ["nats-route://127.0.0.1:{seed}"]' if seed else ""
    return f'''server_name: {name}
cluster {{
    name: MESH
    listen: "127.0.0.1:{port}"
    pool_size: -1
    compression: off
    {routes}
}}
'''


def routez(server):
    connection = http.client.HTTPConnection("127.0.0.1", server.http_port, timeout=2)
    try:
        connection.request("GET", "/routez")
        response = connection.getresponse()
        same(response.status, 200, "route monitor")
        return json.loads(response.read())
    finally:
        connection.close()


def converge(label, peers, wait=6):
    ids = {client.info["server_id"] for _, client in peers}
    same(len(ids), len(peers), "non-unique NATS identity")
    urls = sorted(f"127.0.0.1:{server.port}" for server, _ in peers)
    names = {client.info["server_id"]: client.info["server_name"] for _, client in peers}
    stop = time.monotonic() + wait
    while time.monotonic() < stop:
        status = []
        solicitors = []
        for server, client in peers:
            same(client.flush(), [], "unexpected duplicate traffic")
            report = routez(server)
            routes = report.get("routes") or []
            remote_ids = {peer["remote_id"] for peer in routes}
            expected = ids - {client.info["server_id"]}
            remote_urls = sorted(client.info.get("connect_urls", []))
            if (remote_ids != expected or report["num_routes"] != len(expected)
                    or remote_urls != urls):
                status.append((client.info["server_name"], len(remote_ids), len(remote_urls)))
            else:
                for route in routes:
                    src, dst = client.info["server_name"], names[route["remote_id"]]
                    explicit = src != "A" and dst == "A"
                    same(route["is_configured"], explicit, f"{src} -> {dst}: configured")
                    if route["did_solicit"]:
                        solicitors.append(tuple(sorted((src, dst))))
        if not status:
            same(len(solicitors), len(peers) * (len(peers) - 1) // 2, "route initiator count")
            same(len(solicitors), len(set(solicitors)), "duplicate route initiators")
            return
        time.sleep(0.025)
    raise AssertionError(f"{label}: incomplete mesh, (name,routes,client_urls)={status}")


def send(sender, recipient, name, phase):
    # A second subscription fences any snapshot and subsequent interest deltas.
    subject = f"ready.{name}.{phase}"
    same(recipient.flush(f"SUB {subject} fence\r\n".encode()), [])
    stop = time.monotonic() + 4
    while time.monotonic() < stop:
        same(sender.flush(publish(subject, b"ready")), [])
        time.sleep(0.015)
        seen = recipient.flush()
        if seen:
            same(seen, [Message(subject, "fence", body=b"ready")] * len(seen))
            break
    else:
        raise AssertionError(f"{phase}: subscription not propagated to {name}")
    same(recipient.flush(b"UNSUB fence\r\n"), [])
    subject = f"inbox.{name}.{phase}"
    bodies = [bytes([n]) + b"\r\n\xff" for n in range(8)]
    same(sender.flush(b"".join(publish(subject, body) for body in bodies)), [])
    for body in bodies:
        same(recipient.event(), Message(subject, "sub", body=body))
    same(recipient.flush(), [], "unexpected duplicate traffic")


def mesh(order, binaries):
    port_a, port_b, port_c, ca, cb, cc, ca2 = ports(7)

    def start(stack, index, name, client, port):
        server = stack.enter_context(run(binaries[order[index]], monitor=True, client_port=client,
                                         config=config(name, port, port_a if index else None)))
        session = server()
        same(session.flush(f"SUB inbox.{name}.> sub\r\n".encode()), [])
        return server, session

    with contextlib.ExitStack() as stack:
        original = stack.enter_context(contextlib.ExitStack())
        a = start(original, 0, "A", ca, port_a)
        b = start(stack, 1, "B", cb, port_b)
        converge("first spoke", [a, b])
        c = start(stack, 2, "C", cc, port_c)
        converge("initial discovery", [a, b, c])
        send(b[1], c[1], "C", "initial")
        send(c[1], b[1], "B", "initial")
        original.close()
        converge("without seed", [b, c])
        send(b[1], c[1], "C", "survive")
        send(c[1], b[1], "B", "survive")
        replacement = start(stack, 0, "A", ca2, port_a)
        check(replacement[1].info["server_id"] != a[1].info["server_id"], "old seed ID reused")
        converge("new seed", [replacement, b, c], wait=12)
        send(b[1], c[1], "C", "rejoin")
        send(c[1], b[1], "B", "rejoin")
        send(replacement[1], b[1], "B", "fromA")
        send(c[1], replacement[1], "A", "toA")
        converge("after traffic", [replacement, b, c])
    print(json.dumps(dict(order=order, mesh=True, urls=True, seed_loss=True, rejoin=True,
                          ordered_payloads=64)), flush=True)


def replace_spoke(order, binaries):
    """A four-node star, not an explicitly preconfigured full mesh.

    Unlike the three-process case, remove the first spoke (which will have
    learned two routes), preserve the seed, and replace the spoke. Both old
    and newly learned peers must reach every other survivor without relaying.
    """
    size = len(order)
    allocated = ports(2 * size + 1)

    def start(stack, index, replacement=False):
        name = chr(65 + index)
        client_port = allocated[-1] if replacement else allocated[size + index]
        cfg = config(name, allocated[index], allocated[0] if index else None)
        server = stack.enter_context(run(binaries[order[index]], monitor=True,
                                         client_port=client_port, config=cfg))
        client = server()
        same(client.flush(f"SUB inbox.{name}.> sub\r\n".encode()), [])
        return server, client

    def exercise_links(peers, phase):
        for (_, origin), (_, recipient) in itertools.permutations(peers, 2):
            send(origin, recipient, recipient.info["server_name"], phase)

    with contextlib.ExitStack() as stack:
        scopes = [stack.enter_context(contextlib.ExitStack()) for _ in order]
        nodes = [start(scopes[i], i) for i in range(size)]
        converge("star", nodes, wait=10)
        exercise_links(nodes, "initial")
        scopes[1].close()
        kept = [nodes[0], *nodes[2:]]
        converge("one spoke down", kept, wait=8)
        exercise_links(kept, "live")
        newcomer = start(stack, 1, True)
        check(newcomer[1].info["server_id"] != nodes[1][1].info["server_id"], "old ID reused")
        nodes[1] = newcomer
        converge("new spoke", nodes, wait=9)
        exercise_links(nodes, "restored")
        converge("after traffic", nodes)
    print(json.dumps(dict(order=order, mesh=True, urls=True, spoke_restarted=True,
                          ordered_payloads=(size * 2 + size - 2) * (size - 1) * 8)), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parity", required=True, type=Path)
    parser.add_argument("--go", required=True, type=Path)
    parser.add_argument("--rust", required=True, type=Path)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--pairings", default="GGG,RRR,GRR,RGG,RGR,RRG,GGR,GRG")
    selection.add_argument("--all-four", action="store_true", help="all 16 four-server orders")
    args = parser.parse_args()
    sys.path.insert(0, str(args.parity.resolve()))
    from wire import Message, check, ports, publish, run, same
    paths = {"G": args.go.resolve(strict=True), "R": args.rust.resolve(strict=True)}
    orders = (["".join(order) for order in itertools.product("GR", repeat=4)]
              if args.all_four else args.pairings.split(","))
    for order in orders:
        if len(order) not in (3, 4) or not set(order) <= set(paths):
            parser.error(f"unknown server order {order!r}")
        if len(order) == 4:
            replace_spoke(order, paths)
        else:
            mesh(order, paths)
