#!/usr/bin/env python3
"""Loopback monitor semantics; distinct from the 13 field shapes and fixed matrix."""
from __future__ import annotations

import argparse
from http.client import HTTPConnection
import json
from pathlib import Path
import shutil
import tempfile
import time

from fetch_oracle import HERE
from js_cases import ARGS, answer, create, durable, put
from ops_cases import http
from parity import compare, digest
from topology_cases import configs, reach
from wire import LOCAL, TIMEOUT, Message as M, check, ports, publish, run, same

TESTS = {}


def case(fn):
    fn.paired = False
    TESTS["behavior." + fn.__name__] = fn
    return fn


def plain(clients, target):
    conn = HTTPConnection(LOCAL, clients.http_port, timeout=TIMEOUT)
    try:
        conn.request("GET", target)
        resp = conn.getresponse()
        return resp.status, resp.getheader("Content-Type").split(";")[0], resp.read().strip()
    finally:
        conn.close()


@case
def no_nodes(exe):
    with run(exe, monitor=True) as cs:
        return same(plain(cs, "/raftz"), (404, "text/plain", b"No Raft nodes registered"))


@case
def queue_selection(exe):
    with run(exe, monitor=True) as cs:
        same(http(cs, "/ipqueuesz?all=true&queues=_missing_"), {})
        # An idle SendQ is not always present in the default response.
        end = time.monotonic() + 1
        while True:
            data = http(cs, "/ipqueuesz?all=t&queues=SendQ")
            if data == {"SendQ": {"pending": 0}} or time.monotonic() >= end:
                break
        same(data, {"SendQ": {"pending": 0}})
        same(plain(cs, "/ipqueuesz?all=yes")[0], 400)
        return data


@case
def process_telemetry(exe):
    with run(exe, monitor=True) as cs:
        c = cs()
        c.flush(b"SUB window.* 1\r\n" + publish("window.x", b"payload"))
        first = http(cs, "/varz")
        second = http(cs, "/varz")
        same(second["http_req_stats"]["/varz"], first["http_req_stats"]["/varz"] + 1)
        check(isinstance(second["config_digest"], str), "must not expose null config digest")
        check(second["cpu"] >= 0 and second["mem"] > 0, "process telemetry from procfs")
        same(second["tls_timeout"], 2)
        same(second["key_algorithms"], ["ed25519"])
        same([second[k] for k in ("in_client_msgs", "in_client_bytes", "out_client_msgs", "out_client_bytes")],
             [1, 7, 1, 7])
        return {"metrics": ["cpu", "rss", "tls_timeout", "key_algorithms", "requests", "wire_volume"]}


@case
def consumer_configuration(exe):
    with run(exe, args=ARGS, monitor=True) as cs:
        c = cs(no_responders=True)
        create(c, storage="file", metadata={"project": "monitor"})
        durable(c)
        put(c, 1)
        summary = http(cs, "/jsz")
        check("account_details" not in summary, "nested details sent by default")
        same(summary["config"]["strict"], True)
        check(summary["config"]["store_dir"].startswith("store/"), "store path not tracked")
        uri = "/jsz?accounts=true&streams=true&consumers=true"
        for show in (False, True):
            row = http(cs, uri + ("&config=true" if show else ""))["account_details"][0]
            stream = row["stream_detail"][0]
            consumer = stream["consumer_detail"][0]
            same(("config" in stream, "config" in consumer), (show, show))
            same((stream["name"], consumer["name"], stream["state"]["messages"]), ("CASE", "C", 1))
            if show:
                same(stream["config"]["metadata"], {"project": "monitor", "_nats.req.level": "0"})
                same(consumer["config"]["ack_policy"], "explicit")
        same(http(cs, "/varz")["jetstream"]["limits"]["default_max_consumers"], 1000)
        return [stream["name"], consumer["name"], stream["config"]["metadata"]]


ACCOUNTS = """accounts {
 A: { users: [{user: guestA, password: fixtureA}] }
 B: { users: [{user: guestB, password: fixtureB}] }
}
"""


def member(cs, account, **options):
    return cs(user="guest" + account, no_responders=True, **{"pass": "fixture" + account}, **options)


@case
def account_imports(exe):
    with run(exe, config=ACCOUNTS, monitor=True) as cs:
        a, b = member(cs, "A"), member(cs, "B")
        same(a.flush(b"SUB orders.* 1\r\n"), [])
        same(b.flush(b"SUB other.* 2\r\n"), [])
        details = http(cs, "/accountz?acc=A")["account_detail"]
        same([details[k] for k in ("name_tag", "client_connections", "leafnode_connections", "expired",
                                   "complete", "jetstream_enabled")], ["A", 1, 0, False, True, False])
        same(details["sublist_stats"]["num_subscriptions"], details["subscriptions"])
        local = {item["local_subject"]: (item["subject"], item["share"]) for item in details["imports"]}
        return same(local, {
            "$SYS.REQ.USER.INFO": ("$SYS.REQ.USER.A.INFO", True),
            "$SYS.REQ.ACCOUNT.PING.STATZ": ("$SYS.REQ.ACCOUNT.A.STATZ", False),
            "$SYS.REQ.ACCOUNT.PING.CONNZ": ("$SYS.REQ.ACCOUNT.A.CONNZ", False),
            "$SYS.REQ.SERVER.PING.CONNZ": ("$SYS.REQ.ACCOUNT.A.CONNZ", False),
        })


@case
def tenant_connection_visibility(exe):
    with run(exe, config=ACCOUNTS, monitor=True) as cs:
        a, b = member(cs, "A"), member(cs, "B")
        a.flush(b"SUB alpha 1\r\n")
        b.flush(b"SUB beta 2\r\n")
        opts = dict(account="B", auth=True, subscriptions=True)
        for op in ("SERVER.PING.CONNZ", "ACCOUNT.PING.CONNZ"):
            data = answer(a, "$SYS.REQ." + op, opts)["data"]
            same(data["total"], 1)
            rows = data["connections"]
            same([r["cid"] for r in rows], [a.info["client_id"]])
            row = rows[0]
            same((row["account"], row["authorized_user"], row["name_tag"]), ("A", "guestA", "A"))
            same(sorted(row["subscriptions_list"]), ["_INBOX.parity", "alpha"])
            check("fixture" not in json.dumps(data), "raw credentials in telemetry")
            bare = answer(a, "$SYS.REQ." + op, {})["data"]["connections"][0]
            check("authorized_user" not in bare and "account" not in bare, "opt-in fields exposed")
            check(bare["rtt"] and bare["rtt"] != "0s", "RTT missing")
        rows = answer(a, "$SYS.REQ.ACCOUNT.PING.STATZ", opts)["data"]["account_statz"]
        same([r["acc"] for r in rows], ["A"])
        same([r["cid"] for r in http(cs, "/connz?acc=B")["connections"]], [b.info["client_id"]])
        return ["CONNZ", "STATZ", "local-only", "opt-in-user"]


@case
def explicit_imports(exe):
    config = """accounts {
 A: {users: [{user: guestA, password: fixtureA}], exports: [{stream: "feed.>"}, {service: "answer"}]}
 B: {users: [{user: guestB, password: fixtureB}], imports: [
   {stream: {account: A, subject: "feed.>"}, prefix: "other"},
   {service: {account: A, subject: "answer"}, to: "remote.answer"}
 ]}
}
"""
    with run(exe, config=config, monitor=True) as cs:
        a, b = member(cs, "A"), member(cs, "B")
        same(b.flush(b"SUB other.feed.> x\r\n"), [])
        same(a.flush(publish("feed.data", b"msg")), [])
        same(b.event(), M("other.feed.data", "x", body=b"msg"))
        imports = http(cs, "/accountz?acc=B")["account_detail"]["imports"]
        rows = {r["type"]: [r["subject"], r["local_subject"]] for r in imports if r["account"] == "A"}
        return same(rows, {"service": ["answer", "remote.answer"], "stream": ["feed.>", "other.feed.>"]})


@case
def active_cache(exe):
    with run(exe, config=ACCOUNTS, monitor=True) as cs:
        sink, first, second = member(cs, "A"), member(cs, "A"), member(cs, "A")
        foreign = member(cs, "B")
        same(foreign.flush(b"SUB region.* foreign\r\n"), [])
        packet = publish("region.eu", b"one")
        same(first.flush(packet), [])
        same(sink.flush(b"SUB region.* local\r\nUNSUB local 2\r\n"), [])
        for publisher in (first, second):
            same(publisher.flush(packet), [])
            same(sink.event(), M("region.eu", "local", body=b"one"))
            if publisher is first:
                metric = http(cs, "/accountz?acc=A")["account_detail"]["sublist_stats"]
                check(metric["num_cache"] > 0, "no cached subscription")
        same(first.flush(packet), [])
        same(sink.flush(), [])
        same(foreign.flush(), [])
        metric = http(cs, "/accountz?acc=A")["account_detail"]["sublist_stats"]
        check(metric["num_removes"] >= 1 and metric["num_matches"] > 0, "no removal or match recorded")
        same(sink.flush(b"SUB region.* again\r\n"), [])
        same(first.flush(packet), [])
        same(sink.event(), M("region.eu", "again", body=b"one"))
        same(sink.flush(b"UNSUB again\r\n"), [])
        same(first.flush(packet), [])
        same(sink.flush(), [])
        return ["no-interest", "added", "two-deliveries", "auto-unsub", "tenant-isolation", "resubscribe", "removed"]


def disable_case(name):
    def exercise(exe):
        with run(exe, config=f"{name}: true\n", monitor=True) as cs:
            c = cs()
            same(c.flush(b"SUB region.* 1\r\n" + publish("region.eu", b"data") * 4),
                 [M("region.eu", "1", body=b"data")] * 4)
            metric = http(cs, "/accountz?acc=%24G")["account_detail"]["sublist_stats"]
            check(metric["num_matches"] >= 1, "matching must remain enabled")
            return same([metric["num_cache"], metric["cache_hit_rate"]], [0, 0])
    exercise.__name__ = name
    case(exercise)


def edge_case(kind):
    def exercise(exe):
        p1, p2, c1, c2 = ports(4)
        cfg1, cfg2 = configs(kind, p1, p2)
        with run(exe, config="server_name: Left\n" + cfg1 + "\n", monitor=True, client_port=c1) as left:
            with run(exe, config="server_name: Right\n" + cfg2 + "\n", monitor=True, client_port=c2) as right:
                pub, sub = left(), right()
                same(sub.flush(b"SUB right.> route\r\n"), [])
                reach(pub, sub, "right")  # wait for service interest before taking the baseline
                def stats(cs):
                    return next(r for r in http(cs, "/accstatz")["account_statz"] if r["acc"] == "$G")
                before = [stats(x) for x in (left, right)]
                header = b"NATS/1.0\r\nWatch: yes\r\n\r\n"
                payload = b"data\xff\0"
                same(pub.flush(publish("right.volume", payload, header=header) * 8), [])
                for _ in range(8):
                    same(sub.event(), M("right.volume", "route", header=header, body=payload))
                same(sub.flush(), [])
                after = [stats(x) for x in (left, right)]
                result = {}
                for i, direction in enumerate(("sent", "received")):
                    new, old = after[i][direction], before[i][direction]
                    def diff(now, then):
                        return [now[k] - then[k] for k in ("msgs", "bytes")]
                    same(diff(new, old), [8, (len(header) + len(payload)) * 8])
                    for edge in ("routes", "gateways", "leafs"):
                        same(diff(new[edge], old[edge]), diff(new, old) if edge == kind + "s" else [0, 0])
                    result[direction] = diff(new, old)
                return result
    exercise.__name__ = "wire_counter_" + kind
    case(exercise)


disable_case("disable_sublist_cache")
disable_case("no_sublist_cache")
for protocol in ("route", "gateway", "leaf"):
    edge_case(protocol)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, default=HERE / "oracle/nats-server")
    p.add_argument("--rust", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    args = p.parse_args()
    out = args.report.resolve()
    go, rust = args.go.resolve(), args.rust.resolve()
    if out in (go, rust) or out.exists():
        p.error("choose a new report path")
    with tempfile.TemporaryDirectory() as d:
        copy = Path(d) / rust.name
        shutil.copyfile(rust, copy)
        copy.chmod(0o700)
        args.report = Path(d) / "report.json"
        result = compare(p, args, TESTS, go, copy)
        report = json.loads(args.report.read_text())
        report["monitor_behavior_sha256"] = digest(Path(__file__))
        report["dependencies"] = {name: digest(HERE/name) for name in
                                  ("wire.py", "ops_cases.py", "topology_cases.py", "js_cases.py", "parity.py")}
        out.write_text(json.dumps(report, indent=2) + "\n")
        return result


if __name__ == "__main__":
    raise SystemExit(main())
