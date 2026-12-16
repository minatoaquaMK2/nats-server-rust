#!/usr/bin/env python3
"""Independent, optional deeper checks; these do not redefine the baseline gate."""
from __future__ import annotations

import argparse
import base64
import binascii
import contextlib
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
import time

from fetch_oracle import HERE
from parity import compare, digest
from js_cases import (js, create, durable, delivery, fetch, commit, put, get, answer, api, api_error,
                      state, consumer_state, acked)
from ops_cases import fields, http
from topology_cases import configs, reach
from wire import LOCAL, Message as M, ports, run, same, check, publish, enc

TESTS = {}


def probe(group):
    def register(f):
        f.paired = False
        name = group + "." + f.__name__
        check(name not in TESTS, f"duplicate {name}")
        TESTS[name] = f
        return f
    return register


@probe("identity")
def advertised_id(exe):
    with run(exe) as clients:
        c, b = clients(), clients()
        same(c.info["server_id"], b.info["server_id"])
        check(c.info["client_id"] != b.info["client_id"], "unique client ids")
        server_id = c.info["server_id"]
        check(re.fullmatch("[A-Z2-7]{56}", server_id), "server_id should be a 56-char NATS server ID")
        data = base64.b32decode(server_id)
        same(data[0], 13 << 3, "NATS server prefix")
        same(int.from_bytes(data[-2:], "little"), binascii.crc_hqx(data[:-2], 0), "public ID checksum")
        return [c.info["server_name"] == server_id, c.info["client_ip"], c.info["api_lvl"]]


@probe("identity")
def user_info(exe):
    cfg = 'accounts { DEMO: { users: [{user: guest, password: local}] } }\n'
    with run(exe, config=cfg) as clients:
        c = clients(user="guest", **{"pass": "local"}, no_responders=True)
        response = answer(c, "$SYS.REQ.USER.INFO", {})
        return same(fields(response["data"], "account", "user"), dict(account="DEMO", user="guest"))


SYSTEM = '''system_account: SYS
accounts { SYS: { users: [{user: audit, password: fixture}] } }
server_name: reporting
'''


def sys_op(exe, name, target="PING"):
    with run(exe, config=SYSTEM) as clients:
        c = clients(user="audit", **{"pass": "fixture"}, no_responders=True)
        destination = c.info["server_id"] if target == "ID" else target
        if name == "STATSZ":
            # A TCP readiness socket is short-lived but its close is asynchronous.
            # Wait for server-side proof that only the real protocol connection
            # remains. Never filter out an unexpected connection or retry STATSZ.
            deadline = time.monotonic() + 2.0
            while True:
                view = answer(c, "$SYS.REQ.SERVER.PING.CONNZ", {})
                same(view["server"]["id"], c.info["server_id"], "CONNZ server")
                rows = view["data"]["connections"]
                cids = [row["cid"] for row in rows]
                if view["data"]["num_connections"] == 1 and cids == [c.info["client_id"]]:
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"CONNZ barrier: expected only {c.info['client_id']}; observed {cids}")
                time.sleep(0.015)
        response = answer(c, "$SYS.REQ.SERVER." + destination + "." + name, {})
        same(response["server"]["id"], c.info["server_id"])
        same(response["server"]["name"], "reporting")
        if name == "HEALTHZ":
            return same(response["data"], {"status": "ok", "status_code": 200})
        if name == "VARZ":
            same(response["data"]["server_id"], c.info["server_id"])
            return same(fields(response["data"], "max_payload", "server_name", "auth_required"),
                        dict(max_payload=1048576, server_name="reporting", auth_required=True))
        if name == "CONNZ":
            rows = response["data"]["connections"]
            current = next(r for r in rows if r["cid"] == c.info["client_id"])
            return fields(current, "name", "kind", "type", "ip")
        if name == "STATSZ":
            return same(fields(response["statsz"], "connections", "active_accounts", "active_servers"),
                        dict(connections=1, active_accounts=1, active_servers=1), "STATSZ after CONNZ barrier")
        raise ValueError(name)


def register_system(operation, mode):
    def examine(exe):
        return sys_op(exe, operation, mode)
    examine.__name__ = mode.lower() + "_" + operation.lower()
    probe("system")(examine)


for operation in ("VARZ", "HEALTHZ", "CONNZ", "STATSZ"):
    register_system(operation, "PING")
register_system("HEALTHZ", "ID")


@probe("extended_monitor")
def filtered_connections(exe):
    with run(exe, monitor=True) as clients:
        a, b = clients(name="left"), clients(name="right")
        same(a.flush(b"SUB one a\r\n"), [])
        same(b.flush(b"SUB two b\r\n"), [])
        out = []
        for client in (a, b):
            data = http(clients, f'/connz?cid={client.info["client_id"]}&subs=true')
            same(data["num_connections"], 1)
            same(len(data["connections"]), 1)
            row = data["connections"][0]
            same(row["cid"], client.info["client_id"])
            out.append(fields(row, "name", "subscriptions_list"))
        return out


@probe("extended_monitor")
def closed_connection(exe):
    with run(exe, monitor=True) as clients:
        old = clients(name="closed")
        cid = old.info["client_id"]
        old.sock.close()
        end = time.monotonic() + 1.2
        while time.monotonic() < end:
            data = http(clients, f"/connz?state=closed&cid={cid}")
            for row in data["connections"]:
                if row["cid"] == cid:
                    return fields(row, "name", "reason")
            time.sleep(0.025)
        raise AssertionError("closed session absent from /connz?state=closed")


@probe("extended_monitor")
def http_base_path(exe):
    with run(exe, config='http_base_path: "/observe"\n', monitor=True) as clients:
        return same(http(clients, "/observe/healthz"), {"status": "ok"})


@probe("extended_monitor")
def jetstream_totals(exe):
    with run(exe, args=["-js", "-sd", "store"], monitor=True) as clients:
        c = clients(no_responders=True)
        create(c)
        put(c, 1)
        durable(c)
        data = http(clients, "/jsz?accounts=1&streams=1&consumers=1")
        top = fields(data, "streams", "consumers", "messages")
        same(top, dict(streams=1, consumers=1, messages=1))
        stream = data["account_details"][0]["stream_detail"][0]
        return [top, stream["name"], stream["consumer_detail"][0]["name"]]


@probe("extended_monitor")
def subscriptions_alias(exe):
    with run(exe, monitor=True) as clients:
        c = clients()
        same(c.flush(b"SUB demo.* aa\r\nSUB q workers bb\r\n"), [])
        data = http(clients, "/subscriptionsz?subs=1")
        return same(sorted((x["subject"], x["sid"], x.get("qgroup", "")) for x in data["subscriptions_list"]
                           if x["cid"] == c.info["client_id"]), [("demo.*", "aa", ""), ("q", "bb", "workers")])


@probe("stream")
def start_sequence(exe):
    with js(exe) as c:
        create(c, first_seq=7)
        before = same(state(c), dict(messages=0, first_seq=7, last_seq=6, consumer_count=0))
        return [before, put(c, 7)]


@probe("stream")
def discard_new(exe):
    with js(exe) as c:
        create(c, discard="new", max_msgs=1)
        put(c, 1)
        err = api_error(answer(c, "events.b", b"new"), (503, 10077))
        same(state(c)["last_seq"], 1)
        return [err, get(c, {"seq": 1}, 1, "events.a", b"payload")]


@probe("stream")
def max_size(exe):
    with js(exe) as c:
        create(c, max_msg_size=4)
        put(c, 1, b"size")
        denied = answer(c, "events.b", b"12345")["error"]
        same(state(c)["last_seq"], 1)
        return denied


@probe("stream")
def expected_stream(exe):
    with js(exe) as c:
        create(c)
        hdr = b"NATS/1.0\r\nNats-Expected-Stream: OTHER\r\n\r\n"
        err = api_error(answer(c, "events.a", b"elsewhere", hdr), (400, 10060))
        same(state(c)["messages"], 0)
        return [err, put(c, 1, header=hdr.replace(b"OTHER", b"CASE"))]


@probe("stream")
def expected_subject(exe):
    with js(exe) as c:
        create(c)
        put(c, 1)
        put(c, 2, b"b", "events.b")
        hdr = b"NATS/1.0\r\nNats-Expected-Last-Subject-Sequence: 0\r\n\r\n"
        err = api_error(answer(c, "events.a", b"stale", hdr), (400, 10071))
        return [err, put(c, 3, header=hdr.replace(b": 0", b": 1"))]


@probe("stream")
def rollup_per_subject(exe):
    with js(exe) as c:
        create(c, allow_rollup_hdrs=True)
        put(c, 1)
        put(c, 2, b"keep", "events.b")
        put(c, 3, b"current", header=b"NATS/1.0\r\nNats-Rollup: sub\r\n\r\n")
        return [same(state(c), dict(messages=2, first_seq=2, last_seq=3, consumer_count=0)),
                get(c, {"seq": 2}, 2, "events.b", b"keep")]


@probe("stream")
def purge_subject_keep(exe):
    with js(exe) as c:
        create(c)
        for idx, key in enumerate(["a", "b", "a", "b", "a"], 1):
            put(c, idx, bytes([idx]), "events." + key)
        result = api(c, "STREAM.PURGE.CASE", "stream_purge", {"filter": "events.a", "keep": 1})
        same(result["purged"], 2)
        return [same(state(c), dict(messages=3, first_seq=2, last_seq=5, consumer_count=0)),
                get(c, {"seq": 2}, 2, "events.b", b"\x02"),
                get(c, {"seq": 5}, 5, "events.a", b"\x05")]


@probe("stream")
def direct_get(exe):
    with js(exe) as c:
        create(c, allow_direct=True)
        put(c, 1)
        put(c, 2, b"last")
        out = []
        for subj, body, seq, payload in [
            ("$JS.API.DIRECT.GET.CASE", enc({"seq": 1}), "1", b"payload"),
            ("$JS.API.DIRECT.GET.CASE.events.a", b"", "2", b"last"),
        ]:
            msg = c.request(subj, body)
            same(msg.body, payload)
            first, *lines = msg.header.decode().strip().split("\r\n")
            same(first, "NATS/1.0")
            hdr = dict(line.split(": ", 1) for line in lines)
            check(bool(hdr.pop("Nats-Time-Stamp")), "missing timestamp")
            out.append(same(hdr, {"Nats-Stream": "CASE", "Nats-Subject": "events.a", "Nats-Sequence": seq}))
        return out


@probe("stream")
def per_subject_state(exe):
    with js(exe) as c:
        create(c)
        put(c, 1)
        put(c, 2, b"b", "events.b")
        put(c, 3)
        response = api(c, "STREAM.INFO.CASE", "stream_info", {"subjects_filter": "events.>"})
        return same(response["state"]["subjects"], {"events.a": 2, "events.b": 1})


@probe("stream")
def mirror(exe):
    with js(exe) as c:
        create(c)
        put(c, 1)
        api(c, "STREAM.CREATE.DUP", "stream_create", {"name": "DUP", "mirror": {"name": "CASE"},
                                                     "storage": "memory"})
        put(c, 2, b"new")
        end = time.monotonic() + 4
        while time.monotonic() < end:
            info = api(c, "STREAM.INFO.DUP", "stream_info")
            if info["state"]["messages"] == 2:
                m = api(c, "STREAM.MSG.GET.DUP", "stream_msg_get", {"seq": 2})["message"]
                return same((m["subject"], base64.b64decode(m["data"])), ("events.a", b"new"))
            time.sleep(0.05)
        raise TimeoutError("mirror did not replicate both messages")


@probe("stream")
def subject_transform(exe):
    with js(exe) as c:
        create(c, subject_transform={"src": "events.>", "dest": "archive.>"})
        put(c, 1)
        return get(c, {"seq": 1}, 1, "archive.a", b"payload")


def await_count(c, expected):
    end = time.monotonic() + 1.5
    while time.monotonic() < end:
        sample = state(c)
        if sample["messages"] == expected:
            return sample
        time.sleep(0.03)
    raise AssertionError(f"expected {expected} messages, latest {sample}")


@probe("stream")
def age_expiration(exe):
    with js(exe) as c:
        create(c, max_age=300_000_000)
        put(c, 1)
        same(state(c)["messages"], 1)
        return [await_count(c, 0), put(c, 2)]


@probe("consume")
def headers_only(exe):
    with js(exe) as c:
        create(c)
        put(c, 1)
        durable(c, headers_only=True)
        ev = fetch(c)
        data = delivery(ev, header=b"NATS/1.0\r\nNats-Msg-Size: 7\r\n\r\n", body=b"")
        commit(c, ev)
        return data


@probe("consume")
def interest(exe):
    with js(exe) as c:
        create(c, retention="interest")
        put(c, 1, b"none")
        first = await_count(c, 0)
        durable(c)
        put(c, 2)
        second = await_count(c, 1)
        ev = fetch(c)
        delivery(ev, seq=2)
        commit(c, ev)
        return [first, second, await_count(c, 0)]


@probe("consume")
def work_queue(exe):
    with js(exe) as c:
        create(c, retention="workqueue")
        durable(c)
        put(c, 1)
        ev = fetch(c)
        delivery(ev)
        same(state(c)["messages"], 1)
        commit(c, ev)
        return await_count(c, 0)


@probe("consume")
def work_queue_overlap(exe):
    with js(exe) as c:
        create(c, retention="workqueue")
        durable(c)
        return api(c, "CONSUMER.DURABLE.CREATE.CASE.D", "consumer_create",
                   {"stream_name": "CASE", "config": {"durable_name": "D", "ack_policy": "explicit"}},
                   error=(400, 10099))


@probe("consume")
def multi_filter(exe):
    with js(exe) as c:
        create(c)
        for seq, key in enumerate("abc", 1):
            put(c, seq, key.encode(), "events." + key)
        durable(c, filter_subjects=["events.a", "events.c"])
        a, b = fetch(c), fetch(c)
        return [delivery(a, pending=1, body=b"a"),
                delivery(b, seq=3, delivered=2, subject="events.c", body=b"c")]


@probe("consume")
def last_per_subject(exe):
    with js(exe) as c:
        create(c)
        for seq, key in enumerate("aba", 1):
            put(c, seq, key.encode(), "events." + key)
        durable(c, deliver_policy="last_per_subject", filter_subject="events.>")
        a, b = fetch(c), fetch(c)
        return [delivery(a, seq=2, pending=1, subject="events.b", body=b"b"),
                delivery(b, seq=3, delivered=2, body=b"a")]


@probe("consume")
def deliver_new(exe):
    with js(exe) as c:
        create(c)
        put(c, 1)
        durable(c, deliver_policy="new")
        put(c, 2, b"next")
        return delivery(fetch(c), seq=2, body=b"next")


@probe("consume")
def batch_ack_all(exe):
    with js(exe) as c:
        create(c)
        for i in range(1, 4):
            put(c, i, bytes([i]))
        durable(c, ack_policy="all")
        events = [fetch(c, {"batch": 3, "no_wait": True}), c.event(), c.event()]
        for i, ev in enumerate(events, 1):
            delivery(ev, seq=i, delivered=i, pending=3-i, body=bytes([i]))
        commit(c, events[-1])
        return acked(c, 3)


@probe("consume")
def ack_out_of_order(exe):
    with js(exe) as c:
        create(c)
        put(c, 1)
        put(c, 2)
        durable(c)
        first, second = fetch(c), fetch(c)
        delivery(first, pending=1)
        delivery(second, seq=2, delivered=2)
        commit(c, second)
        partial = consumer_state(c)
        same(partial["num_ack_pending"], 1)
        same(partial["ack_floor"]["consumer_seq"], 0)
        commit(c, first)
        return [partial, acked(c, 2)]


@probe("consume")
def expires_empty(exe):
    with js(exe) as c:
        create(c)
        durable(c)
        msg = fetch(c, {"batch": 1, "expires": 150_000_000})
        check(msg.header.startswith(b"NATS/1.0 408 "), "empty expired request should return 408")
        return msg


@probe("consume")
def redelivery_deadline(exe):
    with js(exe) as c:
        create(c)
        durable(c, ack_wait=250_000_000)
        put(c, 1)
        delivery(fetch(c))
        again = fetch(c, {"batch": 1, "expires": 1_500_000_000})
        result = delivery(again, delivered=2, attempt=2)
        commit(c, again)
        return [result, consumer_state(c)]


@probe("recover")
def file_duplicate(exe):
    with tempfile.TemporaryDirectory() as directory:
        hdr = b"NATS/1.0\r\nNats-Msg-Id: persisted\r\n\r\n"
        with js(exe, directory) as c:
            create(c, storage="file")
            put(c, 1, header=hdr)
        with js(exe, directory) as c:
            return [put(c, 1, header=hdr, duplicate=True), same(state(c)["messages"], 1)]


@probe("recover")
def pending_redelivery(exe):
    with tempfile.TemporaryDirectory() as directory:
        with js(exe, directory) as c:
            create(c, storage="file")
            durable(c, ack_wait=250_000_000)
            put(c, 1)
            delivery(fetch(c))
        with js(exe, directory) as c:
            next_ev = fetch(c, {"batch": 1, "expires": 1_800_000_000})
            result = delivery(next_ev, attempt=2, delivered=2)
            commit(c, next_ev)
            return [result, consumer_state(c)]


@probe("recover")
def non_contiguous(exe):
    with tempfile.TemporaryDirectory() as directory:
        with js(exe, directory) as c:
            create(c, storage="file")
            for i in range(1, 6):
                put(c, i, bytes([i]))
            same(api(c, "STREAM.MSG.DELETE.CASE", "stream_msg_delete", {"seq": 3})["success"], True)
            same(api(c, "STREAM.PURGE.CASE", "stream_purge", {"seq": 2})["purged"], 1)
        with js(exe, directory) as c:
            return [same(state(c), dict(messages=3, first_seq=2, last_seq=5, consumer_count=0)),
                    get(c, {"seq": 2}, 2, "events.a", b"\x02"),
                    api(c, "STREAM.MSG.GET.CASE", "stream_msg_get", {"seq": 3}, error=(404, 10037)),
                    put(c, 6)]


@probe("recover")
def memory_is_volatile(exe):
    with tempfile.TemporaryDirectory() as directory:
        with js(exe, directory) as c:
            create(c, storage="memory")
            put(c, 1)
        with js(exe, directory) as c:
            return api(c, "STREAM.INFO.CASE", "stream_info", error=(404, 10059))


@contextlib.contextmanager
def routed(first, second, defaults=False):
    a, b, ca, cb = ports(4)
    left, right = configs("route", a, b)
    if defaults:
        left = left.replace(", pool_size: -1, compression: off", "")
        right = right.replace(", pool_size: -1, compression: off", "")
    with run(first, config="server_name: West\n" + left + "\n", client_port=ca) as l:
        with run(second, config="server_name: East\n" + right + "\n", client_port=cb) as r:
            yield l, r


def route_pair(label):
    def define(callback):
        def native(exe):
            return callback(exe, exe)

        def rust_dials(exe, oracle):
            return callback(oracle, exe)

        def rust_accepts(exe, oracle):
            return callback(exe, oracle)
        for fn, suffix in [(native, "native"), (rust_dials, "dialer"), (rust_accepts, "listener")]:
            fn.__name__ = label + "_" + suffix
            probe("routed")(fn)
            fn.paired = fn is not native
        return callback
    return define


@route_pair("request")
def routed_request(first, second):
    with routed(first, second) as (l, r):
        c, worker = l(), r()
        same(c.flush(b"SUB reply.> route\r\n"), [])
        same(worker.flush(b"SUB svc.> route\r\n"), [])
        reach(c, worker, "svc")
        reach(worker, c, "reply")
        hdr = b"NATS/1.0\r\nScenario: parity\r\n\r\n"
        c.send(publish("svc.hello", b"test", "reply.case", hdr))
        req = same(worker.event(), M("svc.hello", "route", "reply.case", hdr, b"test"))
        worker.send(publish(req.reply, b"ack"))
        resp = same(c.event(), M("reply.case", "route", body=b"ack"))
        return [req, resp]


@route_pair("queue")
def routed_queue(first, second):
    with routed(first, second) as (l, r):
        sender, remote = l(), r()
        same(remote.flush(b"SUB jobs.> workers route\r\n"), [])
        # Before joining a second worker, require a real remote queue delivery.
        reach(sender, remote, "jobs")
        same(sender.flush(b"SUB jobs.now workers here\r\nSUB jobs.now fanout\r\n"), [])
        same(remote.flush(b"SUB jobs.now another audit\r\n"), [])
        done = time.monotonic() + 2.0
        while True:
            sender.flush(publish("jobs.now", b"prime"))
            time.sleep(0.035)
            warm_remote = remote.flush()
            if any(v.sid == "audit" for v in warm_remote):
                break
            check(time.monotonic() < done, "second queue not propagated")
        raw = [str(i).encode() for i in range(24)]
        combined = sender.flush(b"".join(publish("jobs.now", body) for body in raw))
        limit = time.monotonic() + 2.0
        while time.monotonic() < limit:
            combined += remote.flush()
            combined += sender.flush()
            if len([v for v in combined if v.body != b"prime"]) >= 3 * len(raw):
                break
            time.sleep(0.025)
        groups = {"here": "workers", "route": "workers", "audit": "another", "fanout": "plain"}
        actual = []
        for ev in combined:
            same(ev, M("jobs.now", ev.sid, body=ev.body))
            if ev.body != b"prime":
                actual.append([groups[ev.sid], ev.body])
        same(sorted(actual), sorted([g, body] for g in set(groups.values()) for body in raw),
             "one delivery per subject and distinct queue across a route")
        return {"groups": sorted(set(groups.values())), "deliveries": len(actual)}


@route_pair("defaults")
def routed_defaults(first, second):
    with routed(first, second, defaults=True) as (l, r):
        a, b = l(), r()
        same(a.flush(b"SUB left.> route\r\n"), [])
        same(b.flush(b"SUB right.> route\r\n"), [])
        return [len(reach(a, b, "right")), len(reach(b, a, "left"))]


@route_pair("advertise")
def routed_info(first, second):
    with routed(first, second) as (l, r):
        a, b = l(), r()
        same(b.flush(b"SUB right.> route\r\n"), [])
        reach(a, b, "right")
        expected = sorted([f"{LOCAL}:{l.port}", f"{LOCAL}:{r.port}"])
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            same(a.flush(), [])
            same(b.flush(), [])
            if all(sorted(c.info.get("connect_urls", [])) == expected for c in (a, b)):
                return [same(a.info.get("cluster"), "parity"), same(b.info.get("cluster"), "parity"), 2]
            time.sleep(0.03)
        raise AssertionError("missing two discovered client URLs in INFO")


@route_pair("reconnect")
def routed_reconnect(first, second):
    a, b, ca, cb = ports(4)
    left, right = configs("route", a, b)
    with contextlib.ExitStack() as stack:
        owner = stack.enter_context(contextlib.ExitStack())
        l = owner.enter_context(run(first, config="server_name: West\n" + left + "\n", client_port=ca))
        r = stack.enter_context(run(second, config="server_name: East\n" + right + "\n", client_port=cb))
        local, sender = l(), r()
        same(local.flush(b"SUB towest.> route\r\n"), [])
        reach(sender, local, "towest")
        owner.close()
        same(sender.flush(), [])
        with run(first, config="server_name: West\n" + left + "\n", client_port=ca) as replacement:
            reader = replacement()
            check(reader.info["server_id"] != local.info["server_id"], "restart requires a new instance")
            same(reader.flush(b"SUB newwest.> route\r\n"), [])
            return len(reach(sender, reader, "newwest"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rust", type=Path)
    mode.add_argument("--oracle-only", action="store_true")
    mode.add_argument("--list", action="store_true")
    parser.add_argument("--suite", default="all")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    selected = set(args.suite.split(","))
    legal = {"all", *TESTS, *(k.split(".")[0] for k in TESTS)}
    if not selected <= legal:
        parser.error(f"unknown case: {selected - legal}")
    tests = {k: v for k, v in TESTS.items() if {"all", k, k.split(".")[0]} & selected}
    if args.list:
        print("\n".join(tests))
        return 0
    go = args.go.resolve()
    rust = args.rust.resolve() if args.rust else None
    destination = args.report
    for path in (go, rust):
        if path and not (path.is_file() and os.access(path, os.X_OK)):
            parser.error(f"executable not found: {path}")
    if destination and destination.resolve() in (go, rust):
        parser.error("report and executables must differ")
    with tempfile.TemporaryDirectory() as d:
        if rust:
            copy = Path(d) / rust.name
            shutil.copyfile(rust, copy)
            copy.chmod(0o700)
            rust = copy
        args.report = Path(d) / "extended-evidence.json"
        code = compare(parser, args, tests, go, rust)
        record = json.loads(args.report.read_text())
        record["extended_script_sha256"] = digest(Path(__file__))
        if destination:
            destination.write_text(json.dumps(record, indent=2) + "\n")
        return code


if __name__ == "__main__":
    raise SystemExit(main())
