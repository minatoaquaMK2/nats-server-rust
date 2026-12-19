#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline negative controls. Only copies in memory are changed."""
import argparse
from copy import deepcopy
import json
from pathlib import Path

from receipts import addresses, check, chronology, lifecycle, read, sdk, trace
from check_replay import replay_controls


def one(rows, event, stage):
    return next(r for r in rows if r["event"] == event and r.get("stage") == stage)


def reject(label, expected, fn, *args):
    try:
        fn(*args)
    except ValueError as exc:
        check(expected in str(exc), f"{label} failed for an unrelated reason: {exc}")
        print(f"caught {label}: {exc}")
    else:
        raise ValueError(f"missed {label}")


def controls(out):
    status = read(out / "status.json")
    check(status["state"] == "COLLECTED", "expected a complete trace")
    base = out / "pair-1/rust"
    ports = addresses(read(base / "config.json"))
    session, disk, journal = (trace(base / f"{n}.ndjson") for n in ("session", "disk", "processes"))
    paths = {key: status["binaries"][name]["path"] for key, name in (("server", "rust"), ("client", "client"))}
    paths["uid"] = status["uid"]
    obs = sdk(session, disk, ports, 0)
    result, starts = lifecycle(journal, obs, paths, ports, 0)
    chronology(session, disk, journal)

    for label, event, stage, edit, reason in (
        ("different CID", "barrier", "elected", lambda r: r["connection"].update(CID=0), "connection changed"),
        ("extra dial", "barrier", "advanced", lambda r: r.update(event="dial"), "expected barrier"),
        ("lost ACK", "confirmed", "AUDIT-2", lambda r: r.update(event="delivery"), "expected confirmed"),
        ("replay", "delivery", "WORK-3", lambda r: r["metadata"].update(NumDelivered=2), "delivery"),
        ("cross-delivery", "delivery", "AUDIT-2", lambda r: r["metadata"].update(Consumer="WORK"), "delivery"),
        ("wrong payload", "delivery", "AUDIT-2", lambda r: r.update(body="order-3"), "body"),
        ("lost floor", "barrier", "elected",
         lambda r: r["view"]["Consumers"][0]["ack_floor"].update(stream_seq=1), "WORK SDK position"),
        ("wrong backlog", "progress", "AUDIT-2",
         lambda r: r["view"]["Consumers"][1].update(num_pending=0), "AUDIT SDK position"),
        ("new durable", "barrier", "joined",
         lambda r: r["view"]["Consumers"][1].update(created="other"), "AUDIT identity"),
        ("missing replica", "barrier", "joined",
         lambda r: r["view"]["Stream"]["cluster"]["replicas"].pop(), "membership"),
        ("old leader", "barrier", "elected",
         lambda r: r["view"]["Stream"]["cluster"].update(leader=result["summary"]["old"]), "leadership"),
    ):
        other = deepcopy(session)
        edit(one(other, event, stage))
        reject(label, reason, sdk, other, disk, ports, 0)

    cold = deepcopy(disk)
    one(cold, "observer", None)["view"]["Consumers"][0]["ack_floor"]["consumer_seq"] -= 1
    reject("lost disk floor", "WORK SDK position", sdk, session, cold, ports, 0)
    for label, event, stage, edit, reason in (
        ("different inode", "socket", "stopped", lambda r: r["sockets"][0].update(inode=0), "socket changed"),
        ("different owner", "socket", "advanced", lambda r: r["sockets"][1].update(pid=0), "socket changed"),
        ("wrong target", "signal", None, lambda r: r.update(name="other"), "expected signal"),
        ("forced exit", "exit", None, lambda r: r.update(forced=True), "forced"),
        ("old process up", "socket", "elected", lambda r: r["live"].update(other=1), "live"),
        ("different store", "disks", "joined", lambda r: r["stores"].update(A=[0, 0]), "store identity"),
        ("early restart", "release", "elected", lambda r: r.update(event="start"), "expected release"),
    ):
        other = deepcopy(journal)
        edit(one(other, event, stage))
        reject(label, reason, lifecycle, other, obs, paths, ports, 0)

    other = deepcopy(journal)
    one(other, "release", "before")["utc_ns"] = other[-1]["utc_ns"]
    reject("impossible timeline", "supervisor chronology", chronology, session, disk, other)
    # Also exercise the unchanged six checks on actual local replay data.
    n = result["summary"]["old"]
    resume = next(row for row in (base / f"return-{n}.log").read_text().splitlines() if row.startswith("{"))
    before = {"WORK": [2, 2, 2, 2, 3, 0], "AUDIT": [1, 1, 1, 1, 4, 0]}
    replay_controls(json.loads(resume), starts["return", n], before)
    print("PASS offline controls and six local replay controls")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collection", type=Path)
    controls(parser.parse_args().collection)
