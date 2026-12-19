# SPDX-License-Identifier: Apache-2.0
"""Independently check every reachable labelled transition of the clean metadata model."""
from collections import Counter, defaultdict
from typing import NamedTuple
import re


class State(NamedTuple):
    path: str
    phase: str = "Waiting"
    grant: str = "None"
    image: str = "None"
    evidence: str = "None"
    peer: str = "Unknown"
    source: str = "None"
    origin: str = "None"


VIEWS = ("Stable", "Changed", "Later", "Lost")


def successors(s):
    if s.phase == "Waiting":
        for grant in ("Fresh", "Missing", "Old", "Changed", "Later", "Lost"):
            phase = "Reading" if grant == "Fresh" else "Refused"
            yield "Barrier", s._replace(grant=grant, phase=phase)
    elif s.phase == "Reading":
        yield "Advance", s._replace(phase="Newer")
        yield "Capture", s._replace(image="Exact", phase="Checking")
        for image in ("Behind", "OtherTerm", "WrongVoters"):
            yield "Capture", s._replace(image=image, phase="Refused")
    elif s.phase == "Newer":
        yield "Capture", s._replace(image="Advanced", phase="Checking")
    elif s.phase == "Checking":
        for proof in ("Fresh", "Ahead", "Floor", "Behind", "OtherTerm",
                      "Earlier", "Outstanding", "Replaced", "Absent"):
            if proof in ("Fresh", "Ahead") or (proof == "Floor" and s.image == "Exact"):
                yield "Check", s._replace(evidence=proof, peer="Reported", phase="Leader")
            else:
                yield "Check", s._replace(evidence=proof, phase="Ask")
    elif s.phase == "Ask":
        for peer in ("Confirmed", "NotCurrent"):
            yield "Applied", s._replace(peer=peer, phase="Leader")
    elif s.phase == "Leader":
        ok = "Return" if s.path == "Direct" else "InTransit"
        for source in VIEWS:
            phase = ok if source == "Stable" else "Refused"
            yield "Finish", s._replace(source=source, phase=phase)
    elif s.phase == "InTransit":
        for origin in VIEWS:
            phase = "Return" if origin == "Stable" else "Refused"
            yield "Receive", s._replace(origin=origin, phase=phase)
    elif s.phase in ("Return", "Refused"):
        yield "Done", s
    else:
        raise ValueError(f"unknown phase {s.phase}")


def check_graph(dot):
    """Parse TLC -dump dot,actionlabels. Return the state count and action histogram."""
    nodes = {}
    edges = []
    roots = set()
    for line in dot.replace('\\"', '"').splitlines():
        line = line.strip()
        if not re.match(r"^-?\d+ ", line):
            continue
        edge = re.fullmatch(r'(-?\d+) -> (-?\d+) \[label="(\w+)"[^]]*\];?', line)
        if edge:
            edges.append(edge.groups())
            continue
        node = re.match(r'^(-?\d+) \[label="', line)
        if not node or node[1] in nodes:
            raise ValueError(f"invalid or duplicate node {line}")
        fields = re.findall(r'(\w+) = "(\w+)"', line)
        if len(fields) != len(State._fields) or set(dict(fields)) != set(State._fields):
            raise ValueError(f"incomplete state {line}")
        nodes[node[1]] = State(**dict(fields))
        if "style = filled" in line:
            roots.add(nodes[node[1]])
    if roots != {State("Direct"), State("Forwarded")}:
        raise ValueError(f"unexpected initial states {roots}")
    if len(set(nodes.values())) != len(nodes):
        raise ValueError("duplicate states")
    outgoing = defaultdict(set)
    counts = Counter()
    for source, target, action in edges:
        if source not in nodes or target not in nodes:
            raise ValueError(f"unresolved edge {source} -> {target}")
        step = action, nodes[target]
        if step in outgoing[nodes[source]]:
            raise ValueError(f"duplicate edge {source} -> {target}")
        outgoing[nodes[source]].add(step)
        counts[action] += 1
    pending = sorted(roots)
    visited = set()
    while pending:
        state = pending.pop()
        if state in visited:
            continue
        visited.add(state)
        expected = set(successors(state))
        actual = outgoing[state]
        if expected != actual:
            raise ValueError(f"at {state}, missing {sorted(expected - actual)}, "
                             f"unexpected {sorted(actual - expected)}")
        pending.extend(sorted(target for _, target in actual))
    if len(visited) != len(nodes):
        raise ValueError(f"{len(nodes) - len(visited)} unreachable states")
    return len(visited), counts
