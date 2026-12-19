#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline scoring of the optional, isolated four-guest INFO experiment."""
import base64
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys
import zlib

from oracle import require

NODES = set("ABC")
SUBJECTS = {"stream": "$JS.API.STREAM.INFO.CASE", "consumer": "$JS.API.CONSUMER.INFO.CASE.WORK"}
MINORITY = ("early", "during", "after-commit", "later", "stable")
GO = "abd2b2b1086993e1e36dfa50a666745603c99e5911e89fe834b8b451d4b047b2"


def where(rows, **criteria):
    return [r for r in rows if all(r.get(k) == v for k, v in criteria.items())]


def only(rows, **criteria):
    found = where(rows, **criteria)
    require(len(found) == 1, f"expected one record matching {criteria}")
    return found[0]


def expected(method, advanced):
    if method == "stream":
        return [6, 1, 6, 1] if advanced else [5, 1, 5, 1]
    return [int(advanced)] * 4 + [0, 5]


def from_wire(wire, e):
    args = dict(node=e["node"], client=e["client"])
    window = [r for r in where(wire, **args) if e["start"] <= r["ns"] <= e["ns"]]
    req = only(window, direction="out")
    require(req["subject"] == SUBJECTS[e["method"]] and e["sent"] == 1, "wrong call count or subject")
    replies = where(window, direction="in", subject=req["reply"])
    if e["status"] == "NoRespondersError":
        require(replies and not replies[0]["data"] and
                (replies[0]["headers"] or "").startswith("NATS/1.0 503"), "no responder mismatch")
        return e["status"]
    if e["status"] == "TimeoutError":
        require(not replies, "reply marked missing")
        return e["status"]
    require(replies, "missing wire reply")
    payload = json.loads(base64.b64decode(replies[0]["data"], validate=True))
    if e["status"] == "api":
        error = payload["error"]
        require((error["code"], error["err_code"]) == (e["error"], e["code"]), "wrong API refusal")
        return f"{e['error']}/{e['code']}"
    require(e["status"] == "ok" and "error" not in payload, "unexpected SDK result")
    leader = (payload.get("cluster") or {}).get("leader") or ""
    require(leader == e["leader"] and payload["config"]["num_replicas"] == e["replicas"] == 3,
            "leader or replication mismatch")
    if e["method"] == "stream":
        require(e["name"] == payload["config"]["name"] == "CASE", "stream replaced")
        position = [payload["state"][k] for k in ("messages", "first_seq", "last_seq", "consumer_count")]
    else:
        require(e["name"] == payload["name"] == "WORK"
                and e["stream"] == payload["stream_name"] == "CASE", "consumer replaced")
        position = [payload[p][a] for p in ("delivered", "ack_floor") for a in ("consumer_seq", "stream_seq")]
        position += [payload["num_ack_pending"], payload["num_pending"]]
    require(position == e["position"], "wrong SDK position")
    return "with leader" if leader else "without leader"


def check_links(rows, old):
    start, cut, heal = where(rows, step="switch")
    require([r["isolated"] for r in (start, cut, heal)] == [None, old, None], "wrong cut")
    require(heal["ns"]-cut["ns"] >= 24_000_000_000, "short cut")
    require(len({x["ticket"] for x in (start, cut, heal)}) == 3, "missing switch receipt")
    a, b = cut["drops"], heal["drops"]
    require(len(a) == len(b) == 16 and start["drops"] == a, "invalid switch counters")
    port = ord(old) - 64
    for i in range(16):
        x, y = divmod(i, 4)
        dropped = x and y and x != y and port in (x, y)
        require(b[i] > a[i] if dropped else b[i] == a[i], f"unexpected drops {x} to {y}")
    return cut["ns"], heal["ns"]


def check_clients(rows, guests, procs, driver):
    boots = {driver["boot"]}
    require(len(guests) == len(procs) == 6, "guest count")
    for i, name in enumerate("ABC", 1):
        guest, binary = where(guests, node=name)
        ip = f"10.77.0.{11*i}"
        require(guest["uid"] == 1100+i*101 and guest["ip"] == ip
                and "/dev/vda" in guest["volume"], "guest identity")
        start, end = where(procs, node=name)
        boots.add(guest["boot"])
        require(start["boot"] == guest["boot"] == end["boot"]
                and start["action"] == "start" and end["action"] == "stop" and end["rc"] == 0
                and start["pid"] == end["pid"] and start["exe"] == binary["sha256"] == driver["sha256"]
                and binary["program"] == driver["program"] and start["argv"] == binary["argv"]
                and start["argv"][1] == "-c" and len(start["argv"]) == 3, "process continuity")
        client = only(rows, step="connect", name=name)
        require(client["tls"] == "TLSv1.3" and client["ip"] == ip
                and client["source"][0] == "10.77.0.1", "wrong TLS endpoint")
        for s in ("before", "split", "healed"):
            proof = only(rows, step="continuity", node=name, stage=s)
            require(start["ns"] < proof["ns"] < end["ns"] and proof["pid"] == start["pid"]
                    and proof["reconnects"] == 0 and proof["client"] == client["client"]
                    and proof["source"] == client["source"], "lost client or changed process")
        require(all(x["client"] == client["client"] for x in where(rows, step="observe", node=name)),
                "wrong client")
    require(len(boots) == 4, "expected four distinct guest kernels")


def check_disks(path, images, old, new):
    def committed(name, stage):
        filename = f"{name}-{stage}.full.zlib"
        r = only(images, node=name, file=filename)
        data = zlib.decompress((path / filename).read_bytes())
        require(sha256(data).hexdigest() == r["sha256"], "disk receipt differs")
        require(data[:8] == b"NR3FULL1" and sha256(data[40:]).digest() == data[8:40],
                "expected small, intact full image")
        raw = json.loads(data[40:])
        commit = r["committed"]
        require(raw["voter"] == ord(name) - 64 and raw["group"] == r["group"]
                and raw["committed"] == commit and raw["entries"][commit["index"]]["log_id"] == commit,
                "disk identity or commit mismatch")
        return r["committed"]
    require(len(images) == 4 and len({r["group"] for r in images}) == 1, "changed group")
    first = committed(old, "before")
    advanced = committed(new, "advanced")
    isolated = committed(old, "isolated")
    last = committed(old, "recovered")
    require(first["index"] <= isolated["index"] < advanced["index"] <= last["index"]
            and advanced["leader_id"] > first["leader_id"], "committed term or prefix did not advance")
    return dict(before=first, majority=advanced, isolated=isolated, healed=last)


def check_commit(rows, wire, via, start, end):
    pub = only(rows, step="published", via=via, seq=6)
    fetch = only(rows, step="fetch", via=via, seq=1)
    ack = only(rows, step="ack_sync", via=via, subject=fetch["reply"])
    done = only(rows, step="committed", via=via, seq=6, ack=1)
    require(start < pub["ns"] < fetch["ns"] < ack["ns"] < done["ns"] < end, "majority mutation order")
    w = [x for x in where(wire, node=via) if start < x["ns"] < done["ns"]]
    publish = only(w, direction="out", subject="events.a")
    response = only(w, direction="in", subject=publish["reply"])
    item = json.loads(base64.b64decode(response["data"], validate=True))
    require(item["stream"] == "CASE" and item["seq"] == 6
            and not item.get("duplicate") and publish["ns"] < response["ns"] < pub["ns"], "missing PubAck")
    client_ack = only(w, direction="out", subject=fetch["reply"])
    confirm = only(w, direction="in", subject=client_ack["reply"])
    require(not confirm["data"] and not confirm["headers"]
            and fetch["ns"] < client_ack["ns"] < confirm["ns"] < ack["ns"], "missing AckSync")
    return done["ns"]


def score(path):
    def load(key):
        values = list(map(json.loads, (path / (key + ".jsonl")).read_text().splitlines()))
        require(all(a["ns"] <= b["ns"] for a, b in zip(values, values[1:])), "unordered receipts")
        return values
    rows = load("steps")
    driver = only(rows, step="controller")
    program = driver["program"]
    require(driver["sdk"] == "2.17.0" and program in ("candidate", "go") and
            (program == "candidate" or driver["sha256"] == GO), "unverified server or SDK")
    chosen = only(rows, step="selection")
    old, via, initial = chosen["old"], chosen["via"], chosen["initial"]
    require(old == initial[chosen["target"]] and old in NODES and via in NODES - {old}, "wrong split")
    check_clients(rows, load("guests"), load("processes"), driver)
    cut, heal = check_links(rows, old)
    wire = load("wire")
    done = check_commit(rows, wire, via, cut, heal)
    reads = where(rows, step="observe")
    require(len(reads) == 26 and all(a["ns"] <= b["start"] for a, b in zip(reads, reads[1:])),
            "missing or overlapping observations")
    issued = [x for x in wire if x["direction"] == "out" and x["ns"] >= chosen["ns"]
              and x["subject"] in SUBJECTS.values()]
    require(len(issued) == len(reads), "unaccounted INFO requests")
    require(all(e["start"] < e["ns"] for e in reads), "invalid observation timestamps")
    def key(stage, name, method):
        return only(reads, stage=stage, node=name, method=method)

    counts = Counter()
    post = []
    elected = {}
    for m in SUBJECTS:
        created = key("before", old, m)["created"]
        after = key("healed", old, m)["leader"]
        elected[m] = key("elected", via, m)["leader"]
        require(elected[m] in NODES - {old} and after in NODES, "missing leadership change")
        for row in where(reads, method=m):
            result = from_wire(wire, row)
            stage = row["stage"]
            if result in ("with leader", "without leader"):
                require(row["created"] == created, "identity changed")
            if stage in MINORITY:
                require(row["node"] == old and cut <= row["start"] < row["ns"] <= heal, "outside cut")
                advanced = stage in MINORITY[2:]
                require((row["start"] > done if advanced else row["ns"] < done), "invalid read interval")
                counts[m+" "+result] += 1
                if program == "candidate":
                    require(result == "503/10008", "isolated Rust read needs explicit refusal")
                if row["status"] == "ok":
                    require(row["position"] == expected(m, False), "unexpected isolated image")
                    if advanced:
                        post.append(dict(stage=stage, method=m, label=row["leader"], position=row["position"],
                                         seconds=round((row["start"]-cut)/1e9, 6)))
                continue
            require(result == "with leader", "healthy INFO failed")
            if stage == "before":
                require(row["ns"] < cut and row["leader"] == initial[m], "wrong initial role")
            elif stage == "healed":
                require(row["start"] > heal and row["leader"] == after, "incomplete recovery")
            else:
                require(stage in ("elected", "majority") and row["node"] == via
                        and cut < row["start"] < row["ns"] < heal and row["leader"] == elected[m]
                        and (row["ns"] < done if stage == "elected" else row["start"] > done),
                        "majority role or interval")
            require(row["position"] == expected(m, stage in ("healed", "majority")), "wrong committed image")
        for node in NODES:
            for stage in ("before", "healed"):
                key(stage, node, m)
        for stage in ("elected", "majority"):
            key(stage, via, m)
        for stage in MINORITY:
            key(stage, old, m)
        require(key("stable", old, m)["start"] >= cut + 24_000_000_000, "missing stable sample")
    summary = dict(program=program, old=old, target=chosen["target"], initial=initial, majority=elected,
                   duration_s=round((heal-cut)/1e9, 6), committed_s=round((done-cut)/1e9, 6),
                   observed=dict(counts), prior_image_after_commit=post)
    if program == "candidate":
        require(len(set(initial.values())) == len(set(elected.values())) == 1, "expected one shared group")
        summary["disks"] = check_disks(path, load("images"), old, elected["stream"])
    return summary


if __name__ == "__main__":
    for item in sys.argv[1:]:
        root = Path(item)
        require(not (root / "failure.log").exists(), "preserve failed run")
        result = score(root)
        require(json.loads((root / "score.json").read_text()) == result, "summary mismatch")
        print(root.name, json.dumps(result, sort_keys=True))
