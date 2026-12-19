#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check immutable SDK receipts independently of the driver and summarize samples."""
from collections import Counter
import json
from pathlib import Path
import sys

from oracle import require, write

METHODS = ("stream", "consumer")
NODES = set("ABC")


def select(rows, event, **kw):
    return [e for e in rows if e["event"] == event and all(e.get(k) == v for k, v in kw.items())]


def one(rows, event, **kw):
    found = select(rows, event, **kw)
    require(len(found) == 1, f"{event} {kw} multiplicity")
    return found[0]


def check_info(e, advanced):
    info = e["info"]
    require(info and "error" not in e, f"{e['stage']} {e['node']} {e['method']} failed")
    cfg = info["config"]
    require(cfg["num_replicas"] == 3, "wrong replica count")
    if e["method"] == "stream":
        state = info["state"]
        seq = 1 + int(advanced)
        require((cfg["name"], cfg["subjects"], cfg["storage"]) == ("OBSERVE", ["observe.values"], "file"),
                "wrong stream")
        require([state[k] for k in ("messages", "first_seq", "last_seq", "consumer_count")]
                == [seq, 1, seq, 1], "stream state")
    else:
        require((info["stream_name"], info["name"], cfg["durable_name"], cfg["ack_policy"])
                == ("OBSERVE", "WORK", "WORK", "explicit"), "wrong consumer")
        pos = [info[k][axis] for k in ("delivered", "ack_floor") for axis in ("consumer_seq", "stream_seq")]
        require(pos == [int(advanced)] * 4 and (info["num_pending"], info["num_ack_pending"]) == (1, 0),
                "consumer position")
    require(info["created"] and not info["created"].startswith("0001-"), "missing creation timestamp")
    return (info.get("cluster") or {}).get("leader", "")


def lifecycle(rows, paused, begin, end, cold):
    require(all(a["clock"] <= b["clock"] for a, b in zip(rows, rows[1:])), "event order")
    require(begin["paused"] == end["paused"] and set(begin["paused"]) == paused, "wrong paused set")
    require(end["clock"] - begin["clock"] >= 24_000_000_000, "short pause")
    for n in NODES:
        if cold and n in paused:
            starts, exits = select(rows, "start", name=n), select(rows, "exit", name=n)
            signals = select(rows, "signal", name=n)
            require(len(starts) == len(exits) == len(signals) == 2 and starts[0]["pid"] != starts[1]["pid"],
                    "cold lifecycle")
            require(exits[0]["clock"] <= begin["clock"] < end["clock"] <= starts[1]["clock"]
                    and starts[0]["cwd"] == starts[1]["cwd"] and starts[0]["argv"] == starts[1]["argv"],
                    "original process or restart path")
            for first, stop, last in zip(starts, signals, exits, strict=True):
                require(first["argv"][1:] == ["-c", "server.conf"] and
                        first["pid"] == stop["pid"] == last["pid"] and stop["signal"] == "SIGTERM"
                        and not last["forced"] and last["code"] == 0, "unclean cold restart")
            continue
        first, last = one(rows, "start", name=n), one(rows, "exit", name=n)
        require(first["argv"][1:] == ["-c", "server.conf"] and first["pid"] == last["pid"]
                and not last["forced"] and last["code"] == 0, "unexpected process lifecycle")
        signals = select(rows, "signal", name=n)
        expect = ["SIGSTOP", "SIGCONT", "SIGTERM"] if n in paused else ["SIGTERM"]
        require([s["signal"] for s in signals] == expect and all(s["pid"] == first["pid"] for s in signals),
                "unexpected signals")
        if n in paused:
            stop = one(rows, "stopped", name=n, pid=first["pid"])
            require(signals[0]["clock"] <= stop["clock"] <= begin["clock"] < end["clock"]
                    <= signals[1]["clock"], "sampling outside pause")
    disks = one(rows, "disks", stage="before")["stores"]
    require(len({tuple(x) for x in disks.values()}) == 3
            and disks == one(rows, "disks", stage="after")["stores"], "original stores")
    for n in NODES:
        calls = select(rows, "sdk", node=n)
        for phase in ([True, False] if cold else [False]):
            require(len({(x["server"], x["cid"], x["socket"]) for x in calls
                         if (cold and x["stage"] == "after") == phase}) == 1, "connection changed")
    for e in select(rows, "sdk") + select(rows, "raftz"):
        require(e["start"] <= e["clock"], "observation order")
        if e["stage"] in ("alone", "burst-alone", "after-pair", "end", "elected", "advanced", "advance"):
            require(begin["clock"] <= e["start"] <= e["clock"] <= end["clock"]
                    and e["node"] not in paused, "wrong pause interval or endpoint")
        elif e["stage"] == "after":
            require(e["start"] >= end["clock"], "early recovery")
        else:
            require(e["clock"] <= begin["clock"], "late setup")
        if e.get("method") in METHODS:
            require(e["sent"] == 1, "multiple or missing requests")


def group(e, m):
    matches = [(k, g) for k, g in e["groups"].items() if k.startswith(m[0].upper() + "-R3")]
    require(len(matches) == 1, "ambiguous group")
    name, g = matches[0]
    require((g["size"], g["quorum_needed"]) == (3, 2), "wrong quorum")
    return name, g


def score_trial(rows, go, kind):
    chosen = one(rows, "chosen", scenario=kind)
    primary, leaders = chosen["primary"], chosen["leaders"]
    resume = kind in ("resume", "cold")
    require(primary == leaders["stream" if resume else kind] and primary in NODES, "wrong target")
    paused = {primary} if resume else NODES - {primary}
    begin, end = one(rows, "begin"), one(rows, "end")
    lifecycle(rows, paused, begin, end, kind == "cold")
    require(one(rows, "sdk", method="setup")["info"]["seq"] == 1, "setup PubAck")
    require(len(select(rows, "sdk", method="advance")) == int(resume), "unexpected mutation")
    if resume:
        ack = one(rows, "sdk", method="advance")["info"]
        require(ack["ack"]["seq"] == 2 and ack["confirmed"] == {"consumer_seq": 1, "stream_seq": 1},
                "missing PubAck or AckSync")
    summary = dict(primary=primary, initial=leaders, readings={})
    if not resume:
        wave = one(rows, "sdk", stage="burst-alone", method="burst", node=primary)
        probes = wave["info"]
        require(len(probes) == 16 and len({x["socket"] for x in probes}) == 16, "incomplete minority group")
        outcomes = Counter()
        for i, item in enumerate(probes):
            api = item.get("api") or {}
            require(item["method"] == METHODS[i % 2] and item["sent"] == 1 and item["origin"] == primary
                    and item["server"] == wave["server"], "wrong minority group dispatch")
            if "error" in item:
                denied = (api.get("code"), api.get("err_code")) == (503, 10008)
                require(go or denied, "missing explicit minority group rejection")
                result = "503/10008" if denied else item["error"]
            else:
                require(go, "minority group success")
                observed = check_info(dict(item, node=primary, stage=wave["stage"]), False)
                ref = one(rows, "sdk", stage="observe", method=item["method"])
                require(item["info"]["created"] == ref["info"]["created"], "minority asset replaced")
                result = "with leader" if observed else "without leader"
            outcomes[item["method"] + " " + result] += 1
        summary["burst"] = dict(outcomes)
    for m in METHODS:
        ref = one(rows, "sdk", stage="observe", method=m)
        require(check_info(ref, False) == leaders[m], "leader mismatch")
        original = ref["info"]["created"]
        for e in select(rows, "sdk", method=m):
            if "error" not in e:
                require(e["info"]["created"] == original, "asset replaced")
        for n in NODES:
            require(check_info(one(rows, "sdk", stage="before", method=m, node=n), False) == leaders[m],
                    "unstable at setup")
        after = {check_info(one(rows, "sdk", stage="after", method=m, node=n), resume) for n in NODES}
        require(len(after) == 1 and after <= NODES, "leader missing or divergent after recovery")
        result = summary["readings"][m] = dict(after=after.pop())
        if go:
            name, before = group(one(rows, "raftz", stage="before", node=leaders[m]), m)
            require(ref["info"]["cluster"]["raft_group"] == name and before["state"] == "LEADER"
                    and before["id"] == before["leader"] and before.get("leader_since"), "initial role")
            name2, recovered = group(one(rows, "raftz", stage="after", node=primary), m)
            require(name2 == name, "group replaced")
        samples = select(rows, "sdk", stage="alone", method=m)
        if resume:
            require(not samples, "unexpected solitary reader")
            elected = check_info(one(rows, "sdk", stage="elected", method=m), False)
            require(elected in NODES - paused and check_info(
                one(rows, "sdk", stage="advanced", method=m), True) == elected, "new pair leader")
            result.update(elected=elected)
            if go and leaders[m] == primary:
                require(recovered["term"] > before["term"], "old leader failed to learn higher term")
                result.update(before_term=before["term"], recovered_term=recovered["term"])
            continue
        require(len(samples) == (25 if go else 4), "missing minority samples")
        states = []
        for e in samples:
            if "error" in e:
                api = e.get("api") or {}
                denied = (api.get("code"), api.get("err_code")) == (503, 10008)
                require(denied or go, "Rust minority must reject explicitly")
                status = "503/10008" if denied else e["error"]
            else:
                leader = check_info(e, False)
                require(go, "Rust minority success")
                status = "with leader" if leader else "without leader"
            states.append(status)
        result.update(outcomes=dict(Counter(states)))
        if not go:
            continue
        a, b = [select(rows, "raftz", stage=s) for s in ("alone", "after-pair")]
        require(len(a) == len(b) == len(samples), "missing monitor samples")
        for i, e in enumerate(samples):
            require(a[i]["clock"] <= e["start"] <= e["clock"] <= b[i]["start"], "unbracketed sample")
        if primary != leaders[m]:
            continue
        # Observe timing only. Neither 10s nor 20s is a wall-time assertion.
        def is_leader(row):
            group_name, g = group(row, m)
            require(group_name == name, "different group")
            return g["state"] == "LEADER" and bool(g.get("leader_since"))

        def elapsed(row, key="start"):
            return round((row[key] - begin["clock"]) / 1e9, 6)

        observed = [is_leader(x) for x in a]
        require(observed[0] and not observed[-1], "no demotion observed")
        first = observed.index(False)
        require(not any(observed[first:]), "unexpected leadership return in isolation")
        # Bracket the local change by two HTTP requests. Do not substitute
        # the client reply timestamp or infer an exact peer-loss instant.
        result.update(last_leader_sample_s=elapsed(a[first-1]), first_nonleader_sample_s=elapsed(a[first]),
                      nonleader_observed_by_s=elapsed(a[first], "clock"),
                      before=states[0], after_demotion=dict(Counter(states[first:])))
        require(states[0] == "with leader", "initial minority observation missing")
        require(states[-1] == ("without leader" if m == "stream" else "503/10008"),
                "pinned Go terminal INFO observation changed")
        final = one(rows, "raftz", stage="end", node=primary)
        require(b[-1]["clock"] <= wave["start"] <= wave["clock"] <= final["start"]
                and not is_leader(b[-1]) and not is_leader(final), "unbracketed post-demotion burst")
        expected = "stream without leader" if m == "stream" else "consumer 503/10008"
        require(outcomes[expected] == 8, "pinned Go post-demotion burst changed")
    return summary


def score(out):
    require(json.loads((out / "errors.json").read_text()) == [], "driver failures")
    count = json.loads((out / "runs.json").read_text())
    results = {}
    require(1 <= count <= 10, "bad run count")
    for run in range(1, count + 1):
        for name in ("go", "rust"):
            for kind in (*METHODS, "resume", "cold"):
                tag = f"{run}-{name}-{kind}"
                rows = list(map(json.loads, (out / tag / "events.jsonl").read_text().splitlines()))
                results[tag] = score_trial(rows, name == "go", kind)
                print(tag, json.dumps(results[tag], sort_keys=True))
    return results


if __name__ == "__main__":
    score(Path(sys.argv[1]))
