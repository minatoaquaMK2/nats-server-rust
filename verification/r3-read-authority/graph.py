# SPDX-License-Identifier: Apache-2.0
"""Reject missing graph coverage and independently replay every guard decision."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
import re

from oracle import require, write

# Distinct labelled transitions. TLC can emit an identical successor twice
# when two disjuncts hold (e.g. both waiters are satisfied by one Drain).
SIZE = {"Window": (110, 160), "Authority": (1375, 3055), "Reuse": (631, 1309), "Voters": (981, 3422)}
NODE = re.compile(r'^(-?\d+) \[label="(.*?)"[,\]]')
LINK = re.compile(r'^(-?\d+) -> (-?\d+) \[label="(\w+)"')
FIELD = re.compile(r'/\\ (\w+) = "?(\w+)')
STAMPS = dict(Prior=(0, 0), One=(0, 1), Two=(0, 2), Append=(1, 0), Later=(1, 2))


def fields(body):
    text = body.replace(r"\n", "\n").replace(r"\\", "\\").replace(r'\"', '"')
    state = dict(FIELD.findall(text))
    for name, data in re.findall(r"/\\ ([bc]) = \[([^\]]+)\]", text):
        for k, v in re.findall(r"(\w+)\s*\|->\s*(\w+)", data):
            state[name + "_" + k] = v
    return state


def replay(spec, move, a, b, rows, mode="Strict"):
    """Re-evaluate an edge from the observed inputs, including broken variants."""
    used = []

    def row(group, key):
        result = rows[group][key]
        used.append([group, key, result])
        return result

    if spec == "Window":
        if move == "Check":
            require(a["phase"] == "Due" and int(a["age"]) >= 10 and b["phase"] == "Demoted",
                    "check scheduled before eligibility")
        if move == "Tick":
            require(a["age"] == "9" and b["age"] == a["due"], "wrong ticker phase")
    elif spec == "Authority":
        if move == "Voter":
            require(a["world"] == "1" and a["vote"] == "Sent" and a["link"] != "Cut"
                    and b["vote"] in ("B", "C"), "invalid quorum witness")
        elif move == "Authorize":
            cached = mode == "Flag" or (mode == "FrozenCache" and a["cpu"] == "Awake")
            key = a["view"] if a["view"] != "Stable" else (
                "Fresh" if a["vote"] in ("B", "C") or cached else "Missing")
            require(row("Grant", key) and b["stage"] == "Authorized", "grant mismatch")
        elif move == "Capture":
            require(row("Capture", b["image"]) == (b["stage"] == "Captured"), "image mismatch")
        elif move == "Finish":
            require(row("Current", a["view"]) == (b["stage"] == "Returned"), "finish mismatch")
        elif move in ("Restart", "Expire", "NoLeader"):
            require(b["stage"] == "Rejected", "outstanding invocation survived cancellation")
        elif move == "Admit":
            require(b["need"] == ("2" if a["world"] == "3" else "1"), "wrong invocation snapshot")
    elif spec == "Voters":
        pair = "B" + b["b_delivered"] + "C" + b["c_delivered"]
        if move.startswith("Receive"):
            peer = move[-1].lower()
            round_id = "1" if a["second"] == "Absent" else "2"
            require(b[peer+"_delivered"] == (round_id if mode == "Arrival" else a[peer+"_granted"]),
                    "delivery order")
        if move.startswith("Grant"):
            peer = move[-1]
            require(a[peer.lower()+"_promised"] == "FALSE" and a["network"] in ("Both", peer),
                    "unreachable grant")
        for index, group in enumerate(("VoterFirst", "VoterSecond"), 1):
            votes = 1 + sum(int(b[p+"_delivered"]) >= index for p in "bc")
            require(row(group, pair) == (votes >= 2), "incorrect distinct-voter quorum")
    elif spec == "Reuse":
        if move == "Drain":
            keys = {b[k] for k in ("left", "right") if a[k] != b[k]}
            require(len(keys) == 1, "ambiguous watermark")
            k = keys.pop()
            f = a["first"] == "Waiting" and row("First", k)
            s = False
            if a["second"] == "Waiting":
                if mode == "SingleFlight" and a["first"] == "Waiting":
                    s = row("First", k)
                elif mode == "FirstResult" and a["arrival"] == "Answered":
                    s = k == a["left"]
                else:
                    s = row(a["clock"], k)
            for state, proof, accept in (("first", "left", f), ("second", "right", s)):
                require(b[state] == ("Ready" if accept else a[state])
                        and b[proof] == (k if accept else a[proof]), "queue replay differs")
        elif move == "ReplyTwo":
            require(a["second"] == "Ready" and (mode == "ShareFloor"
                    or int(a["applied"]) >= int(a["floor"])), "read before own floor")
    return used


def validate_table(rows):
    # Independent comparison in Python. Never derive expected order from the Rust output.
    for name, after in {"First": (0, 0), "Same": (0, 1), "Tick": (1, 1)}.items():
        require(rows[name] == {k: v > after for k, v in STAMPS.items()}, f"bad send order {name}")


def check(spec, path, generated, distinct, rows):
    nodes, edges = {}, []
    for line in (path / "graph.dot").read_text().splitlines():
        if m := NODE.match(line):
            nodes[m[1]] = fields(m[2])
        elif m := LINK.match(line):
            edges.append(m.groups())
    initials = 10 if spec == "Window" else 1
    require(distinct == len(nodes) and len(edges) + initials == generated, "TLC dump incomplete")
    unique = sorted(set(edges))
    require((len(nodes), len(unique)) == SIZE[spec], f"review graph size for {spec}")
    usage, witnesses, actions = Counter(), {}, Counter()
    outgoing = defaultdict(set)
    for src, dst, action in unique:
        a, b = nodes[src], nodes[dst]
        actions[action] += 1
        outgoing[src].add(action)
        for group, case, answer in replay(spec, action, a, b, rows):
            usage[f"{group}.{case}.{answer}"] += 1

    def witness(label, condition, state):
        if condition and label not in witnesses:
            witnesses[label] = state

    for key, v in nodes.items():
        require(outgoing[key], "deadlock")
        if spec == "Window":
            if v["phase"] == "Due":
                require("Check" in outgoing[key], "missing check")
            witness("delayed", v["phase"] == "Due" and int(v["age"]) > 20, v)
            witness("on-time", v["phase"] == "Demoted" and v["age"] == "10", v)
        if spec == "Authority":
            if v["stage"] == "Waiting" and v["cpu"] != "Stopped":
                expected = v["vote"] in ("B", "C") and v["view"] == "Stable"
                require(("Authorize" in outgoing[key]) == expected, "lost or extra authorization")
            done = v["stage"] == "Returned"
            witness("before-split-in-flight", done and v["link"] == "Cut" and v["world"] == "3", v)
            witness("resumed-old-leader-refused", v["stage"] == "Rejected" and v["cpu"] == "Awake"
                    and v["view"] == "Stable" and v["need"] == "2", v)
            witness("new-term-fence", v["stage"] == "Rejected" and v["view"] == "Later"
                    and v["image"] == "Exact", v)
            witness("restart", v["stage"] == "Rejected" and v["view"] == "Lost" and v["image"] == "Exact", v)
            witness("healed", done and v["admittedIn"] == "Cut" and v["link"] == "Healed", v)
            for peer in "BC":
                witness(peer, done and v["vote"] == peer and v["link"] == "Up", v)
        if spec == "Voters":
            witness("lost-between-replies", v["network"] == "Neither" and v["second"] == "InMinority"
                    and v["c_delivered"] == "1", v)
            witness("new-term-late-packet", v["second"] == "AfterWrite" and v["b_delivered"] == "1", v)
            for peer in "bc":
                witness("quorum-" + peer, v["network"] == peer.upper() and v[peer+"_delivered"] == "2", v)
            witness("delayed-success", v["committed"] == "TRUE" and v["second"] == "Pending"
                    and v["c_delivered"] == "2", v)
        if spec == "Reuse":
            both = v["first"] == v["second"] == "Answered"
            shared = v["left"] == v["right"]
            witness("one-watermark", both and shared and v["floor"] == "10", v)
            witness("same-time", both and shared and v["right"] == "Two", v)
            witness("serial", both and v["arrival"] == "Answered" and not shared, v)
            witness("cancelled", v["first"] == "Cancelled" and v["second"] == "Answered", v)
            witness("wait", v["second"] == "Ready" and v["floor"] == "10" and v["applied"] == "9", v)
            witness("first-only", v["first"] == "Ready" and v["left"] == "One"
                    and v["second"] == "Waiting", v)
    required = {"Window": 2, "Authority": 7, "Reuse": 6, "Voters": 5}
    require(len(witnesses) == required[spec], f"missing witnesses for {spec}: {list(witnesses)}")
    if spec == "Reuse":
        validate_table(rows)
    write(path / "witnesses.json", witnesses)
    key = lambda d: tuple(sorted(d.items()))
    graph = sorted((key(nodes[a]), op, key(nodes[b])) for a, b, op in unique)
    return dict(states=len(nodes), transitions=len(unique), generated=generated, actions=dict(actions),
                compiled_checks=dict(usage), graph_sha256=sha256(json.dumps(graph).encode()).hexdigest())


def trace(spec, path, log, rows, mode):
    frames = []
    for block in re.split(r"^State \d+: <", log, flags=re.M)[1:]:
        action, state = block.split()[0], fields(block)
        used = replay(spec, action, frames[-1]["state"], state, rows, mode) if frames else []
        frames.append(dict(action=action, state=state, decisions=used))
    require(len(frames) > 1, "missing counterexample")
    write(path / "replay.json", frames)
    return [f["action"] for f in frames[1:]]
