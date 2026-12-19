#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Independent, optional four-guest test of reads with the old leader running."""
import argparse
import asyncio
import contextlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import sys
import time
import traceback

from oracle import HERE, require, write

LAN = HERE.parents[1] / "distribution/clustered/multihost"
sys.path.insert(0, str(LAN))
from lab import Cluster, controller, sha
from consumer_fixture import APIError, DURABLE, NAMES, STREAM, nats
from partition import links
from verify_private import image
from switch_score import score

METHODS = ("stream", "consumer")


async def read(lab, nc, stage, method):
    """One observation. Do not use the bootstrap convergence helper here."""
    lab.original(nc)
    node = nc.node.name
    js = nc.jetstream(timeout=5)
    before = nc.stats["out_msgs"]
    start = time.monotonic_ns()
    try:
        result = (await js.stream_info(STREAM) if method == "stream"
                  else await js.consumer_info(STREAM, DURABLE))
    except APIError as exc:
        # nats-py also turns a protocol-level NoResponders into an APIError
        # with no JSON codes. Never score it as a JetStream refusal.
        data = dict(status="api" if exc.code is not None else "NoRespondersError",
                    error=exc.code, code=exc.err_code, description=exc.description)
    except (nats.errors.TimeoutError, nats.errors.NoRespondersError) as exc:
        data = dict(status=type(exc).__name__)
    else:
        data = dict(status="ok", leader=(result.cluster.leader if result.cluster else None) or "",
                    replicas=result.config.num_replicas, created=str(result.created))
        if method == "stream":
            s = result.state
            data.update(name=result.config.name, position=[s.messages, s.first_seq, s.last_seq, s.consumer_count])
        else:
            d, f = result.delivered, result.ack_floor
            data.update(name=result.name, stream=result.stream_name,
                        position=[d.consumer_seq, d.stream_seq, f.consumer_seq, f.stream_seq,
                                  result.num_ack_pending, result.num_pending])
    count = nc.stats["out_msgs"] - before
    lab.event("observe", node=node, client=nc.client_id, method=method, stage=stage,
              start=start, elapsed_ns=time.monotonic_ns()-start, sent=count, **data)
    lab.original(nc)
    require(count == 1, "unexpected INFO request count")
    return data


async def pair(lab, nc, stage):
    return {m: await read(lab, nc, stage, m) for m in METHODS}


def continuity(lab, clients, stage):
    for p in lab.peers:
        nc = clients[p.name]
        lab.original(nc)
        status = p.status(stage)
        require(status["pid"] == p.pid and status["rc"] is None, "process changed")
        lab.event("continuity", stage=stage, node=p.name, pid=p.pid, client=nc.client_id,
                  source=lab.sessions[nc][1], reconnects=nc.stats["reconnects"])


async def exercise(lab, target):
    await links(lab)
    clients, stream, consumer = await lab.boot()
    initial = dict(stream=stream, consumer=consumer)
    old = initial[target]
    via = sorted(NAMES - {old})[0]
    active, alone = clients[via], clients[old]
    sub = await lab.bind(active)
    await asyncio.sleep(1)
    lab.event("selection", target=target, initial=initial, old=old, via=via)
    for n in sorted(NAMES):
        first = await pair(lab, clients[n], "before")
        require(all(first[m].get("leader") == initial[m] for m in METHODS), "unstable setup")
    continuity(lab, clients, "before")
    if lab.program == "candidate":
        image(lab, lab.nodes[old], "before")
    try:
        await links(lab, old)
        cut = time.monotonic()
        await asyncio.sleep(.1)
        await pair(lab, alone, "early")
        await asyncio.sleep(max(0, cut + 5.1 - time.monotonic()))
        await pair(lab, alone, "during")
        await asyncio.sleep(max(0, cut + 10.5 - time.monotonic()))
        # One attempt on the surviving side. No election polling or retry.
        elected = await pair(lab, active, "elected")
        require(all(x.get("leader") in NAMES - {old} for x in elected.values()), "no majority leader")
        await lab.put(active, 6)
        lab.event("published", via=via, seq=6)
        await lab.ack(active, await lab.fetch(active, sub, 1, 6))
        lab.event("committed", via=via, seq=6, ack=1)
        await pair(lab, alone, "after-commit")
        await pair(lab, active, "majority")
        if lab.program == "candidate":
            new = elected["stream"]["leader"]
            image(lab, lab.nodes[new], "advanced")
            image(lab, lab.nodes[old], "isolated")
        for when, stage in ((16.1, "later"), (24.1, "stable")):
            await asyncio.sleep(max(0, cut + when - time.monotonic()))
            await pair(lab, alone, stage)
        continuity(lab, clients, "split")
        for nc in clients.values():
            await nc.flush(timeout=3)
    finally:
        await links(lab)
    await asyncio.sleep(18)
    for n in sorted(NAMES):
        await pair(lab, clients[n], "healed")
    continuity(lab, clients, "healed")
    require(lab.routes(lab.peers, "recovered"), "missing route after heal")
    if lab.program == "candidate":
        image(lab, lab.nodes[old], "recovered")
    for nc in clients.values():
        await nc.close()
    for node in lab.peers:
        node.stop()


async def run(a):
    routes = controller()
    a.out.mkdir(mode=0o700)
    try:
        async with contextlib.AsyncExitStack() as stack:
            lab = Cluster(stack, a.out, a.program, sha(a.server), a.keygen)
            lab.event("controller", program=a.program, sha256=sha(a.server), keygen=sha(a.keygen),
                      sdk=version("nats-py"), ip=routes, kernel=list(os.uname()),
                      boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip())
            await exercise(lab, a.target)
        result = score(a.out)
        write(a.out / "score.json", result)
        print("PASS", json.dumps(result, sort_keys=True))
    except BaseException:
        (a.out / "failure.log").write_text(traceback.format_exc())
        raise


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("program", choices=("go", "candidate"))
    ap.add_argument("target", choices=METHODS)
    ap.add_argument("server", type=Path)
    ap.add_argument("keygen", type=Path)
    ap.add_argument("out", type=Path)
    asyncio.run(run(ap.parse_args()))
