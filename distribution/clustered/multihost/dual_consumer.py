#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Two independent explicit ACK pull consumers on one fixed R3 file stream."""
import argparse
import asyncio
import contextlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import traceback

import nats
from nats.js.api import AckPolicy, StorageType
from nats.js.errors import NotFoundError

from lab import Cluster, controller
from consumer_fixture import NAMES, STREAM, SUBJECT, consumer_config, same, sha
from verify_private import image, observe, wait_cut

WORK, AUDIT = PAIR = ("WORK", "AUDIT")
LAST = 30
GAP = {WORK: 2, AUDIT: 4}
HEAD = {WORK: LAST, AUDIT: 19}


def message(i):
    return ("events.item", f"{i}/".encode() + bytes(range(256)) * 32,
            {"X-Seq": str(i), "Nats-Msg-Id": f"same-stream-{i}"})


class Pair(Cluster):
    async def start_pair(self):
        for p in self.peers:
            p.validate("empty", True)
            p.start()
        await self.mesh("initial")
        if self.program == "go":
            async def ready():
                return all(b"Self is new JetStream cluster metadata leader" in (log := p.logs())
                           or b"JetStream cluster new metadata leader:" in log for p in self.peers)
            await self.eventually(ready, bool, "metadata")
        clients = {p.name: await self.connect(p) for p in self.peers}
        js = clients["B"].jetstream(timeout=6)
        self.tokens = {}
        self.birth = {}
        self.positions = {}

        async def empty():
            try:
                await js.stream_info(STREAM)
            except NotFoundError as e:
                same(e.err_code, 10059)
                return True
            raise AssertionError("expected a fresh stream")

        await self.eventually(empty, bool, "empty store")
        s = await js.add_stream(name=STREAM, storage=StorageType.FILE, num_replicas=3,
                                subjects=[SUBJECT], duplicate_window=600)
        same((s.config.name, s.config.num_replicas), (STREAM, 3))
        await self.stream(clients["C"], 0, consumers=0)
        await self.send(clients["A"], 1)
        for name, via in zip(PAIR, "BC"):
            await self.create(clients[via], name)
            await self.state(clients["A"], name, 1, 0)
        await self.status(clients["B"], 1, {name: 0 for name in PAIR}, {})
        return clients

    async def create(self, nc, name):
        cfg = consumer_config()
        cfg.name = cfg.durable_name = name
        cfg.ack_wait = 600
        self.event("create", durable=name, via=nc.node.name)
        c = await nc.jetstream(timeout=6).add_consumer(STREAM, config=cfg)
        same((c.name, c.stream_name, c.config.num_replicas), (name, STREAM, 3))
        if name in self.birth:
            assert c.created > self.birth[name]
        self.birth[name] = c.created
        self.positions[name] = [0]*4
        self.event("created", durable=name, created=str(c.created))

    async def state(self, nc, name, total, delivered, gap=None, live=NAMES, waiting=0):
        floor = gap - 1 if gap else delivered
        want = [delivered, delivered, floor, floor, int(bool(gap)), total - delivered, waiting]

        def position(c):
            return [c.delivered.consumer_seq, c.delivered.stream_seq,
                    c.ack_floor.consumer_seq, c.ack_floor.stream_seq,
                    c.num_ack_pending, c.num_pending, c.num_waiting]

        def observed(info):
            if not self.current(info, live):
                return False
            head = position(info)[:4]
            prior = self.positions[name]
            assert all(a <= b for a, b in zip(prior, head)), (name, prior, head)
            assert head[2] <= head[0] and head[3] <= head[1]
            self.positions[name] = head
            return position(info) == want

        js = nc.jetstream(timeout=4)
        c = await self.eventually(lambda: js.consumer_info(STREAM, name), observed, "position " + name)
        same((c.name, c.stream_name, c.config.durable_name, c.config.ack_policy,
              c.config.deliver_subject, c.config.num_replicas, c.created),
             (name, STREAM, name, AckPolicy.EXPLICIT, None, 3, self.birth[name]))
        self.original(nc)
        self.event("position", durable=name, total=total, position=position(c), via=nc.node.name,
                   client=nc.client_id, live=sorted(live), created=str(c.created),
                   leader=c.cluster.leader, group=c.cluster.raft_group)
        return c.cluster

    async def status(self, nc, total, heads, gaps, live=NAMES):
        s = await self.stream(nc, total, live, len(heads))
        same((s.config.name, s.config.storage, s.config.subjects, s.state.first_seq),
             (STREAM, StorageType.FILE, [SUBJECT], 1))
        leaders = {name: await self.state(nc, name, total, head, gaps.get(name), live)
                   for name, head in heads.items()}
        groups = [c.raft_group for c in [s.cluster, *leaders.values()]]
        if self.program == "go":
            assert all(groups) and len(set(groups)) == len(groups), groups
        else:
            same({c.leader for c in leaders.values()}, {s.cluster.leader})
        self.event("groups", stream=s.cluster.leader, total=total, groups=groups,
                   leaders={k: c.leader for k, c in leaders.items()})
        return leaders

    async def send(self, nc, seq, duplicate=False):
        subject, body, headers = message(seq)
        a = await nc.jetstream(timeout=5).publish(subject, body, headers=headers)
        same((a.stream, a.seq, bool(a.duplicate)), (STREAM, seq, duplicate))
        self.event("puback", seq=seq, via=nc.node.name, duplicate=duplicate)

    async def readers(self, nc):
        js = nc.jetstream(timeout=5)
        return {k: await js.pull_subscribe(SUBJECT, durable=k, stream=STREAM) for k in PAIR}

    async def take(self, nc, subs, name, seq, total, *, confirm=True, timeout=5):
        m, = await subs[name].fetch(1, timeout=timeout)
        same((m.subject, m.data, m.headers), message(seq))
        meta = m.metadata
        same((meta.stream, meta.consumer, meta.num_delivered, meta.num_pending,
              meta.sequence.consumer, meta.sequence.stream), (STREAM, name, 1, total-seq, seq, seq))
        self.original(nc)
        self.event("fetch", durable=name, via=nc.node.name, client=nc.client_id, seq=seq,
                   pending=total-seq, confirm=confirm, reply=m.reply)
        self.tokens[name, seq] = m.reply
        if confirm:
            await self.ack(nc, m)
        return m

    async def absent(self, nc):
        async def gone():
            try:
                await nc.jetstream(timeout=4).consumer_info(STREAM, WORK)
            except NotFoundError as e:
                same(e.err_code, 10014)
                return True
            return False
        await self.eventually(gone, bool, "deleted consumer")
        self.event("absent", durable=WORK)

    async def lifecycle(self):
        clients = await self.start_pair()
        nc = clients["C"]
        subs = await self.readers(nc)
        old = await self.take(nc, subs, WORK, 1, 1, confirm=False)
        await self.status(nc, 1, {WORK: 1, AUDIT: 0}, {WORK: 1})
        other = await self.take(nc, subs, AUDIT, 1, 1, confirm=False)
        await self.status(nc, 1, {WORK: 1, AUDIT: 1}, {WORK: 1, AUDIT: 1})
        same(await nc.jetstream(timeout=5).delete_consumer(STREAM, WORK), True)
        await self.absent(nc)
        await self.status(nc, 1, {AUDIT: 1}, {AUDIT: 1})
        await self.create(clients["B"], WORK)
        await self.status(nc, 1, {WORK: 0, AUDIT: 1}, {AUDIT: 1})
        fresh = await self.take(nc, await self.readers(nc), WORK, 1, 1, confirm=False)
        same(old.metadata.timestamp, fresh.metadata.timestamp)
        self.event("recreated", old=old.reply, new=fresh.reply, equal=old.reply == fresh.reply)
        if self.program == "candidate":
            assert old.reply != fresh.reply
            await self.refuse_retired(nc, old.reply)
        await self.status(nc, 1, {WORK: 1, AUDIT: 1}, {WORK: 1, AUDIT: 1})
        await self.ack(nc, fresh)
        await self.status(nc, 1, {WORK: 1, AUDIT: 1}, {AUDIT: 1})
        await self.ack(nc, other)
        await self.status(nc, 1, {WORK: 1, AUDIT: 1}, {})
        await self.two_waiters(nc)
        self.event("complete", mode="lifecycle", count=2)

    async def two_waiters(self, nc):
        # Two pulls for the same subject park independently. Deleting one
        # must end only that request. The other consumes the next append.
        subs = await self.readers(nc)
        removed = asyncio.create_task(nc.request(f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{WORK}",
            b'{"batch":1,"expires":15000000000}', timeout=18))
        survivor = asyncio.create_task(self.take(nc, subs, AUDIT, 2, 2, confirm=False, timeout=15))
        try:
            for name in PAIR:
                await self.state(nc, name, 1, 1, waiting=1)
            same(await nc.jetstream(timeout=5).delete_consumer(STREAM, WORK), True)
            ended = await removed
            same((ended.headers["Status"], ended.data, ended.reply), ("409", b"", ""))
            await self.absent(nc)
            await self.state(nc, AUDIT, 1, 1, waiting=1)
            assert not survivor.done()
            await self.send(nc, 2)
            m = await survivor
            await self.status(nc, 2, {AUDIT: 2}, {AUDIT: 2})
            await self.ack(nc, m)
            await self.status(nc, 2, {AUDIT: 2}, {})
            self.event("independent_waiters", deleted=WORK, status=409, delivered=AUDIT, seq=2)
        finally:
            removed.cancel()
            survivor.cancel()
            await asyncio.gather(removed, survivor, return_exceptions=True)

    async def refuse_retired(self, nc, token):
        try:
            response = await nc.request(token, b"+ACK", timeout=4)
        except nats.errors.NoRespondersError:
            self.event("retired", token=token, status=503)
        else:
            raise AssertionError(response)


    async def retained(self, nc, total):
        js = nc.jetstream(timeout=5)
        for i in range(1, total+1):
            m = await js.get_msg(STREAM, seq=i)
            same(m.seq, i)
            same((m.subject, m.data, m.headers), message(i))
        self.original(nc)
        self.event("retained", count=total, via=nc.node.name)

    def cut(self, node, label, total, heads, gaps, *, recreated=False, expected=None):
        import base64
        import hashlib
        data, state, view = image(self, node, label)
        if expected:
            same(data["cut"]["through"], expected)
        same(state["version"], 6)
        streams, history = state["state"]["streams"], state["history"]
        same(list(streams), [STREAM])
        s = streams[STREAM]
        same((s["seq"], len(s["dedup"]), len(s["messages"])), (total, total, total))
        for i in range(1, total+1):
            subject, payload, headers = message(i)
            m = s["messages"][str(i)]
            same((m["subject"], base64.b64decode(m["data"], validate=True)), (subject, payload))
            lines = base64.b64decode(m["headers"], validate=True).split(b"\r\n")
            for key, value in headers.items():
                assert f"{key}: {value}".encode() in lines
            same(s["dedup"][headers["Nats-Msg-Id"]], [i, m["time"]])
        same(sorted(s["consumers"]), sorted(PAIR))
        same([h["name"] for h in history["entries"]], sorted(PAIR))
        if recreated:
            (stream, boundary), = history["retired"]
            same(stream, STREAM)
            assert s["consumers"][AUDIT]["created"] <= boundary < s["consumers"][WORK]["created"]
        else:
            same(history["retired"], [])
        for h in history["entries"]:
            k = h["name"]
            head, gap = heads[k], gaps[k]
            c = s["consumers"][k]
            same((h["stream"], len(h["issued"])), (STREAM, head))
            same(h.get("generation"), c["created"] if recreated and k == WORK else None)
            same((c["delivery"], c["cursor"], c["floor"], c["stream_floor"], list(c["pending"])),
                 (head, head, gap-1, gap-1, [str(gap)]))
            for i, t in enumerate(h["issued"], 1):
                same((t["seq"], t["attempt"], t["settled"] is None), (i, 1, i == gap))
        digest = hashlib.sha256(json.dumps([streams, history], sort_keys=True).encode()).hexdigest()
        self.event("cut", name=node.name, digest=digest, log=data["cut"]["through"],
                   label=label, recreated=recreated, **view)
        return digest

    async def catch_up(self, lag, nc, start):
        await self.status(nc, LAST, HEAD, GAP, NAMES - {lag.name})
        if self.program == "candidate":
            live = [p for p in self.peers if p != lag]
            target = image(self, nc.node)[2]["through"]
            assert target > start["committed"]["index"] + 128
            await wait_cut(self, nc, live, target, self.tokens[WORK, 1])
            cuts = {self.cut(p, "compacted", LAST, HEAD, GAP) for p in live}
            same(len(cuts), 1)
            same(image(self, lag)[0], start)
            lag.validate("lagging", True, trace=True)
        else:
            self.ids.pop(lag.name)
        lag.start()
        if self.program == "candidate":
            same((await observe(lag, "pre_network_replay"))["applied"], start["committed"])
            installed = await observe(lag, "installed_route_snapshot")
            assert installed["bytes"] > 256 * 1024 and installed["applied"]["index"] >= target
            self.event("installed", node=lag.name, record=installed, old=start["committed"])
            same({self.cut(lag, "installed", LAST, HEAD, GAP, expected=installed["applied"])}, cuts)
        await self.mesh("caught-up")
        reader = await self.connect(lag)
        await self.status(reader, LAST, HEAD, GAP)
        await self.retained(reader, LAST)
        return reader

    async def minority(self, nc):
        assert all(p.status()["rc"] is not None for p in self.peers if p != nc.node)
        # Go checks the 10s lost-quorum interval every 10s. Test after detection.
        delay = 22 if self.program == "go" else 2
        await asyncio.sleep(delay)
        self.event("isolated", name=nc.node.name, seconds=delay)
        if self.program == "candidate":
            before = image(self, nc.node, "minority-before")[0]["committed"]
        probes = [(STREAM, "publish", message(1)[0], b"uncommitted")]
        for k in PAIR:
            probes.extend([(k, "ack", self.tokens[k, GAP[k]], b"+ACK"),
                           (k, "delete", f"$JS.API.CONSUMER.DELETE.{STREAM}.{k}", b"")])
        for k, kind, subject, body in probes:
            try:
                reply = await nc.request(subject, body, timeout=5 if self.program == "candidate" else 2)
            except nats.errors.NoRespondersError:
                outcome = "status-503"
            except nats.errors.TimeoutError:
                if self.program != "go":
                    raise
                outcome = "timeout"
            else:
                assert kind != "ack", (k, reply)
                v = json.loads(reply.data)
                assert not {"seq", "stream", "success"} & v.keys(), v
                same((v["error"]["code"], v["error"]["err_code"]), (503, 10008))
                outcome = "api-503"
            if self.program == "candidate":
                same(outcome, "status-503" if kind == "ack" else "api-503")
            self.original(nc)
            self.event("minority", name=k, kind=kind, outcome=outcome, via=nc.node.name)
        if self.program == "candidate":
            same(image(self, nc.node, "minority-after")[0]["committed"], before)
            self.event("unchanged_commit", node=nc.node.name, committed=before)

    async def cold(self, label, total, heads, gaps, killed=None):
        assert all(p.status()["rc"] is not None for p in self.peers)
        if self.program == "candidate":
            # Replay each original disk with both peers down. The killed
            # server cannot already know about the survivors' next message.
            for p in self.peers:
                p.validate(label, True, trace=True)
                data = image(self, p, label)[0]
                p.start()
                r = await observe(p, "pre_network_replay")
                same((r["applied"], r["committed"], r["snapshot"], r["voters"]),
                     (data["committed"], data["committed"], data["cut"]["through"], [1, 2, 3]))
                assert "ESTAB" not in p.status(label)["sockets"]
                same(list(r["streams"]), [STREAM])
                s = r["streams"][STREAM]
                n, expected = (LAST, HEAD) if p.name == killed else (total, heads)
                same((s["last_seq"], sorted(s["consumers"])), (n, sorted(expected)))
                for k, seq in expected.items():
                    c = s["consumers"][k]
                    gap = gaps.get(k)
                    same((c["delivered"], c["ack_floor"], c["num_ack_pending"], c["num_pending"]),
                         ([seq]*2, [gap-1 if gap else seq]*2, int(bool(gap)), n-seq))
                self.event("pre_network", stage=label, name=p.name, record=r)
                p.stop()
        else:
            self.ids.clear()
        for p in self.peers:
            p.start()
        await self.mesh("rejoined-" + label)
        nc = await self.connect(self.peers[0])
        await self.status(nc, total, heads, gaps)
        await self.retained(nc, total)
        return nc

    async def shutdown(self, nc):
        await nc.close()
        for p in self.peers:
            p.stop()

    async def remove_work(self, nc, n, heads):
        waiter = asyncio.create_task(nc.request(f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{WORK}",
            b'{"batch":1,"expires":15000000000}', timeout=18))
        try:
            await self.state(nc, WORK, n, heads[WORK], waiting=1)
            await self.state(nc, AUDIT, n, heads[AUDIT], GAP[AUDIT], waiting=0)
            same(await nc.jetstream(timeout=5).delete_consumer(STREAM, WORK), True)
            ended = await waiter
            same((ended.headers["Status"], ended.data, ended.reply), ("409", b"", ""))
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        self.event("deleted", name=WORK, waiter=409)
        await self.absent(nc)
        await self.status(nc, n, {AUDIT: heads[AUDIT]}, {AUDIT: GAP[AUDIT]})

    async def exercise(self):
        clients = await self.start_pair()
        both = {k: 0 for k in PAIR}
        leader = (await self.status(clients["A"], 1, both, {}))[WORK].leader
        other, late = sorted(NAMES - {leader})
        lag = self.nodes[late]
        await clients[late].close()
        lag.stop()
        start = image(self, lag, "stopped")[0] if self.program == "candidate" else None
        await self.mesh("lagging", NAMES - {late})
        nc = clients[other]
        await self.status(nc, 1, both, {}, NAMES - {late})
        subs = await self.readers(nc)
        for i in range(1, LAST+1):
            if i > 1:
                await self.send(nc, i)
            for k in PAIR:
                if i <= HEAD[k]:
                    await self.take(nc, subs, k, i, i, confirm=i != GAP[k])
            if i == 12:
                await self.status(nc, i, {k: i for k in PAIR}, GAP, NAMES - {late})
        await self.send(nc, LAST, duplicate=True)
        clients[late] = await self.catch_up(lag, nc, start)
        old = (await self.status(nc, LAST, HEAD, GAP))[WORK].leader
        live = NAMES - {old}
        sessions = {k: await self.readers(clients[k]) for k in sorted(live)}
        await clients[old].close()
        self.nodes[old].stop(kill=True)
        self.event("killed", name=old, pid=self.nodes[old].pid, durable=WORK)
        await self.mesh("survivors", live)
        new = (await self.status(clients[sorted(live)[0]], LAST, HEAD, GAP, live))[WORK].leader
        follower, = live - {new}
        nc = clients[follower]
        n, heads = LAST+1, {k: h+1 for k, h in HEAD.items()}
        await self.send(nc, n)
        for k in PAIR:
            await self.duplicate(nc, self.tokens[k, 1])
            await self.take(nc, sessions[follower], k, heads[k], n)
        same((await self.status(nc, n, heads, GAP, live))[WORK].leader, new)
        self.original(nc)
        self.event("resumed", before=old, after=new, via=follower, client=nc.client_id,
                   reconnects=nc.stats["reconnects"])
        await nc.close()
        self.nodes[follower].stop()
        await self.minority(clients[new])
        await clients[new].close()
        self.nodes[new].stop()

        nc = await self.cold("cold", n, heads, GAP, old)
        await self.send(nc, n, duplicate=True)
        await self.duplicate(nc, self.tokens[WORK, GAP[WORK]], step="resolve_work")
        await self.status(nc, n, heads, {AUDIT: GAP[AUDIT]})
        await self.remove_work(nc, n, heads)
        await self.shutdown(nc)
        nc = await self.cold("deleted", n, {AUDIT: heads[AUDIT]}, {AUDIT: GAP[AUDIT]})
        await self.absent(nc)
        await self.create(nc, WORK)
        await self.status(nc, n, {WORK: 0, AUDIT: heads[AUDIT]}, {AUDIT: GAP[AUDIT]})
        subs = await self.readers(nc)
        old_first = self.tokens[WORK, 1]
        await self.take(nc, subs, WORK, 1, n, confirm=False)
        await self.take(nc, subs, WORK, 2, n)
        n += 1
        await self.send(nc, n)
        heads = {WORK: 2, AUDIT: heads[AUDIT]+1}
        gaps = {WORK: 1, AUDIT: GAP[AUDIT]}
        await self.take(nc, subs, AUDIT, heads[AUDIT], n)
        await self.status(nc, n, heads, gaps)
        if self.program == "candidate":
            target = image(self, nc.node)[2]["through"]
            await wait_cut(self, nc, self.peers, target, self.tokens[WORK, 2])
            cuts = {self.cut(p, "new-generation", n, heads, gaps, recreated=True) for p in self.peers}
            same(len(cuts), 1)
        await self.shutdown(nc)
        nc = await self.cold("recreated", n, heads, gaps)
        if self.program == "candidate":
            await self.refuse_retired(nc, old_first)
            await self.status(nc, n, heads, gaps)
        await self.duplicate(nc, self.tokens[AUDIT, gaps[AUDIT]], step="resolve_audit")
        await self.status(nc, n, heads, {WORK: 1})
        await self.duplicate(nc, self.tokens[WORK, 1], step="resolve_recreated")
        await self.status(nc, n, heads, {})
        subs = await self.readers(nc)
        for k in PAIR:
            heads[k] += 1
            await self.take(nc, subs, k, heads[k], n)
        await self.status(nc, n, heads, {})
        await self.shutdown(nc)
        self.event("complete", mode="recovery", count=n, final_floors=heads)


async def run(args):
    same(version("nats-py"), "2.17.0")
    routes = controller()
    args.out.mkdir(mode=0o700)
    async with contextlib.AsyncExitStack() as stack:
        lab = Pair(stack, args.out, args.program, sha(args.binary), args.keygen)
        lab.event("driver", program=args.program, sha256=sha(args.binary), mode=args.mode,
                  client=version("nats-py"), kernel=list(os.uname()),
                  boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                  uid=os.getuid(), routes=routes, keygen=sha(args.keygen))
        try:
            if args.mode == "lifecycle":
                await lab.lifecycle()
            else:
                await lab.exercise()
        except Exception:
            (args.out / "failure.log").write_text(traceback.format_exc())
            raise
        lab.event("passed", program=args.program)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions must be enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("program", choices=("go", "candidate"))
    parser.add_argument("mode", choices=("lifecycle", "recovery"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("keygen", type=Path)
    parser.add_argument("out", type=Path)
    asyncio.run(run(parser.parse_args()))
