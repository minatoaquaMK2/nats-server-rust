# SPDX-License-Identifier: Apache-2.0
"""Split only the three broker links of our local virtual switch, then heal."""
import asyncio
from pathlib import Path
import secrets
import time

from consumer_fixture import NAMES, same
from verify_compaction import empty, kept, publish
from verify_private import image, refused


async def links(lab, name=None):
    # This control file belongs to the disposable virtual LAN on the driver
    # guest. The fixture never alters host or guest network settings.
    root = Path("/returns")
    generation = 1 + secrets.randbelow(2**52)
    port = ord(name)-64 if name else 0
    assert port in (0, 1, 2, 3)
    request = root / "switch.request"
    staging = root / f"switch-{generation}"
    staging.write_text(f"{generation} {port}\n")
    staging.replace(request)
    deadline = time.monotonic()+5
    while time.monotonic() < deadline:
        try:
            values = [int(v) for v in (root / "switch.response").read_text().split()]
        except FileNotFoundError:
            values = []
        if values[:2] == [generation, port]:
            drops = values[2:]
            same(len(drops), 16)
            lab.event("switch", isolated=name, ticket=generation, drops=drops)
            return drops
        await asyncio.sleep(.05)
    raise TimeoutError("disposable virtual switch did not acknowledge the test")


async def partition(lab):
    await links(lab)
    clients, old, durable = await lab.boot(delayed=True)
    same(old, durable)
    pids = {p.name: p.pid for p in lab.peers}
    subs = {name: await lab.bind(nc) for name, nc in clients.items()}
    live = NAMES - {old}
    first = sorted(live)[0]
    nc = clients[first]
    for seq in range(1, 6):
        msg = await lab.fetch(nc, subs[first], seq)
        if seq == 2:
            pending = msg.reply
        else:
            await lab.ack(nc, msg)
            if seq == 1:
                confirmed = msg.reply
    await lab.info(nc, 5, 1, 1, 0)
    before = image(lab, lab.nodes[old], "united")[0]["committed"]
    try:
        counts = await links(lab, old)
        new = (await lab.info(nc, 5, 1, 1, 0, live)).cluster.leader
        assert new in live and new != old
        follower, = live - {new}
        nc = clients[follower]
        same((await lab.stream(nc, 5, live)).cluster.leader, new)
        await lab.duplicate(nc, confirmed)
        await empty(nc)
        await publish(nc, 6)
        await lab.ack(nc, await lab.fetch(nc, subs[follower], 6, 6))
        await lab.info(nc, 6, 1, 1, 0, live)
        majority = image(lab, lab.nodes[new], "majority")[0]["committed"]
        assert majority["index"] > before["index"] and majority["leader_id"] > before["leader_id"]
        await refused(lab, clients[old], pending, confirmed)
        for p in lab.peers:
            status = p.status("split")
            same((status["pid"], status["rc"]), (pids[p.name], None))
            lab.original(clients[p.name])
            await clients[p.name].flush()
        lab.event("live_split", old=old, new=new, via=follower, pids=pids,
                  client=nc.client_id, prior=before, majority=majority)
    finally:
        after = await links(lab)
    port = ord(old)-64
    for i, (a, b) in enumerate(zip(counts, after)):
        src, dst = divmod(i, 4)
        if src and dst and src != dst and port in (src, dst):
            assert b > a, (i, a, b)
        else:
            same(b, a)
    original = clients[old]
    await lab.info(original, 6, 1, 1, 0)
    await lab.mesh("healed")
    await kept(original, range(1, 7), False)
    await empty(original)
    await lab.duplicate(original, pending, step="close_gap_after_heal")
    await lab.info(original, 6, 6, 0, 0)
    await publish(original, 7)
    await lab.ack(original, await lab.fetch(original, subs[old], 7, 7))
    await lab.stream(original, 7)
    await kept(original, [7], False)
    for p in lab.peers:
        nc = clients[p.name]
        await lab.info(nc, 7, 7, 0, 0)
        await empty(nc)
        lab.original(nc)
        state = p.status("restored")
        same((state["pid"], state["rc"]), (pids[p.name], None))
        assert image(lab, p, "healed")[0]["committed"]["index"] > majority["index"]
        await nc.close()
    for p in lab.peers:
        p.stop()
    lab.event("healed", pids=pids, floor=7, messages=7, via=old,
              reconnects={k: v.stats["reconnects"] for k, v in clients.items()})
