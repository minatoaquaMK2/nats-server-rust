"""Two-way cross-server traffic and one real three-replica failover fixture."""
from __future__ import annotations

import contextlib
import time

from js_cases import api, create, get, put
from wire import LOCAL, Message as M, check, ports, publish, run, same


def configs(kind, p1, p2):
    a, b = f"{LOCAL}:{p1}", f"{LOCAL}:{p2}"
    if kind == "route":
        return (f'cluster {{ name: parity, listen: "{a}", pool_size: -1, compression: off }}',
                f'cluster {{ name: parity, listen: "{b}", pool_size: -1, compression: off, '
                f'routes: ["nats-route://{a}"] }}')
    if kind == "leaf":
        return (f'leafnodes {{ listen: "{a}" }}',
                f'leafnodes {{ remotes: [{{ url: "nats://{a}" }}] }}')
    if kind == "gateway":
        return (f'gateway {{ name: A, listen: "{a}" }}',
                f'gateway {{ name: B, listen: "{b}", gateways: [{{name: A, urls: ["nats://{a}"]}}] }}')
    raise ValueError(kind)


def reach(sender, receiver, prefix):
    """Wait for propagated interest and send a distinct final batch exactly once."""
    warming = M(prefix + ".warm", "route", body=b"wait")
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        same(sender.flush(publish(warming.subject, warming.body)), [], "warmup sender")
        time.sleep(0.045)
        received = receiver.flush()
        if received:
            same(received, [warming] * len(received), "interest warmup")
            break
    else:
        raise TimeoutError(f"no remote interest on {prefix}")
    hdr = b"NATS/1.0\r\nApp: parity\r\n\r\n"
    messages = [M(prefix + ".final", "route", header=hdr, body=bytes([i, 0, 13, 10])) for i in range(8)]
    same(sender.flush(b"".join(publish(ev.subject, ev.body, header=hdr) for ev in messages)), [])
    seen = []
    deadline = time.monotonic() + 3
    while len(seen) < len(messages) and time.monotonic() < deadline:
        for ev in receiver.flush():
            if ev != warming:
                seen.append(ev)
        time.sleep(0.01)
    same(seen, messages, "routed batch; subject, ordering, headers and payload")
    same(receiver.flush(), [], "unexpected extra routed messages")
    return seen


def bridge(first, second, kind):
    p1, p2, c1, c2 = ports(4)
    a, b = configs(kind, p1, p2)
    with run(first, config="server_name: Left\n" + a + "\n", client_port=c1) as left:
        with run(second, config="server_name: Right\n" + b + "\n", client_port=c2) as right:
            client_a, client_b = left(), right()
            check(client_a.info["server_id"] != client_b.info["server_id"], "distinct server identities required")
            same(client_a.flush(b"SUB left.> route\r\n"), [])
            same(client_b.flush(b"SUB right.> route\r\n"), [])
            return [reach(client_a, client_b, "right"), reach(client_b, client_a, "left")]


def eventually(clients, query, reason, timeout=18):
    """Only retry convergence; never retry the final assertions or skip failed peers."""
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            with clients(no_responders=True) as c:
                c.sock.settimeout(1.1)
                return query(c)
        except (AssertionError, TimeoutError, ConnectionError, EOFError) as exc:
            last = str(exc)
        time.sleep(0.12)
    raise TimeoutError(f"{reason}: {last}")


def failover(exe):
    selected = ports(6)
    cs = selected[:3]
    rs = selected[3:]
    names = ["A", "B", "C"]
    with contextlib.ExitStack() as all_servers:
        hosts, owners = {}, {}
        for i, name in enumerate(names):
            routes = ", ".join(f'"nats-route://{LOCAL}:{r}"' for r in rs if r != rs[i])
            config = f'''server_name: {name}
jetstream {{ store_dir: "store" }}
cluster {{
 name: triple
 listen: "{LOCAL}:{rs[i]}"
 routes: [{routes}]
 pool_size: -1
 compression: off
}}
'''
            slot = all_servers.enter_context(contextlib.ExitStack())
            hosts[name] = slot.enter_context(run(exe, config=config, client_port=cs[i]))
            owners[name] = slot

        def form(c):
            data = create(c, storage="file", num_replicas=3)
            cluster = data.get("cluster", {})
            check(cluster.get("leader") in names, f"no stream leader: {cluster}")
            return cluster["leader"]

        first = eventually(hosts["A"], form, "initial stream election")
        with hosts[first](no_responders=True) as c:
            put(c, 1, b"before")
        survivors = [n for n in names if n != first]

        def synchronized(c):
            data = api(c, "STREAM.INFO.CASE", "stream_info")
            cluster = data["cluster"]
            same(cluster["leader"], first)
            same(data["state"]["messages"], 1)
            same(sorted(r["name"] for r in cluster["replicas"] if r.get("current")), survivors)
            return True

        eventually(hosts[first], synchronized, "two current followers")
        owners[first].close()  # only SIGTERM the leader we launched; never a system process
        same(hosts[first].process.poll() is not None, True)

        def recover(c):
            data = api(c, "STREAM.INFO.CASE", "stream_info")
            leader = data.get("cluster", {}).get("leader")
            check(leader in survivors, f"no new live leader: {leader}")
            return leader

        second = eventually(hosts[survivors[0]], recover, "leader replacement")
        with hosts[second](no_responders=True) as c:
            prior = get(c, {"seq": 1}, 1, "events.a", b"before")
            after = put(c, 2, b"after")
            following = get(c, {"seq": 2}, 2, "events.a", b"after")
            return {"prior": prior, "post_ack": after, "post_read": following,
                    "leader_changed": first != second, "replicas": 3}


def install(case):
    def pair(kind):
        def native(exe):
            return bridge(exe, exe, kind)

        def listener(exe, oracle):
            return bridge(exe, oracle, kind)

        def dialer(exe, oracle):
            return bridge(oracle, exe, kind)

        native.__name__ = kind
        listener.__name__ = kind + "_listener"
        dialer.__name__ = kind + "_dialer"
        case("topology")(native)
        case("mixed", paired=True)(listener)
        case("mixed", paired=True)(dialer)

    for kind in ("route", "leaf", "gateway"):
        pair(kind)
    case("replicas")(failover)
