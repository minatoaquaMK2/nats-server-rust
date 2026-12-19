#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Two R3 file streams, one same-named pull durable each, on the isolated LAN."""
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
from consumer_fixture import DURABLE, NAMES, consumer_config, same, sha
from verify_private import image, observe, wait_cut

A, B = "ORDERS", "RETURNS"
SUBJECTS = {A: "orders.>", B: "returns.*"}
LAST = {A: 25, B: 22}
HOLES = {A: 2, B: 4}


def message(name, seq):
    # Deliberately reuse the ID on both streams. Only the subject, body and
    # application header identify which copy was stored and then delivered.
    return (f"{name.lower()}.item", f"{name}/{seq}".encode() + bytes(range(256)) * 24,
            {"X-Origin": name, "Nats-Msg-Id": f"shared-{seq}"})


class Multi(Cluster):
    async def fresh(self):
        for node in self.peers:
            node.validate("empty", True)
            node.start()
        await self.mesh("initial")
        if self.program == "go":
            async def initialized():
                return all(b"Self is new JetStream cluster metadata leader" in (log := p.logs())
                           or b"JetStream cluster new metadata leader:" in log for p in self.peers)
            await self.eventually(initialized, bool, "Go metadata election")
        clients = {p.name: await self.connect(p) for p in self.peers}
        self.creation = {}
        self.tokens = {}

        async def missing(js, name):
            try:
                await js.stream_info(name)
            except NotFoundError as exc:
                same(exc.err_code, 10059)
                return True
            raise AssertionError("expected fresh storage")

        for name, node in zip(SUBJECTS, "BC"):
            js = clients[node].jetstream(timeout=5)
            await self.eventually(lambda: missing(js, name), bool, "fresh " + name)
            s = await js.add_stream(name=name, subjects=[SUBJECTS[name]],
                                    storage=StorageType.FILE, num_replicas=3, duplicate_window=600)
            same((s.config.name, s.config.num_replicas), (name, 3))
            await self.stream_view(clients[node], name, 0, NAMES, 0)
        for name in SUBJECTS:
            await self.put_one(clients["A"], name, 1)
            await self.stream_view(clients["B"], name, 1, NAMES, 0)
        for name in SUBJECTS:
            cfg = consumer_config()
            cfg.ack_wait = 600
            self.event("creating", stream=name, durable=DURABLE)
            info = await clients["C"].jetstream(timeout=5).add_consumer(name, config=cfg)
            same((info.name, info.stream_name, info.config.num_replicas), (DURABLE, name, 3))
            self.creation[name] = info.created
            await self.check(clients["A"], name, 1, 0, None)
        return clients

    async def stream_view(self, nc, name, total, live, consumers):
        js = nc.jetstream(timeout=4)
        s = await self.eventually(lambda: js.stream_info(name),
            lambda v: self.current(v, live) and v.state.consumer_count == consumers
            and v.state.last_seq == total, "stream " + name)
        same((s.config.name, s.config.subjects, s.config.storage, s.config.num_replicas,
              s.state.messages, s.state.first_seq),
             (name, [SUBJECTS[name]], StorageType.FILE, 3, total, int(total > 0)))
        self.event("stream", name=name, via=nc.node.name, leader=s.cluster.leader, group=s.cluster.raft_group,
                   live=sorted(live), count=total, consumers=consumers)
        return s.cluster.leader

    async def check(self, nc, name, total, delivered, hole, live=NAMES, waiting=0):
        leader = await self.stream_view(nc, name, total, live, 1)
        floor = hole - 1 if hole else delivered
        want = [delivered, delivered, floor, floor, int(bool(hole)), total - delivered, waiting]

        def position(v):
            return [v.delivered.consumer_seq, v.delivered.stream_seq, v.ack_floor.consumer_seq,
                    v.ack_floor.stream_seq, v.num_ack_pending, v.num_pending, v.num_waiting]

        js = nc.jetstream(timeout=4)
        c = await self.eventually(lambda: js.consumer_info(name, DURABLE),
            lambda v: self.current(v, live) and position(v) == want, "consumer " + name)
        same((c.stream_name, c.name, c.config.num_replicas, c.config.durable_name,
              c.config.ack_policy, c.config.deliver_subject, c.created),
             (name, DURABLE, 3, DURABLE, AckPolicy.EXPLICIT, None, self.creation[name]))
        if self.program == "candidate":
            same(leader, c.cluster.leader)
        self.original(nc)
        self.event("position", stream=name, leader=c.cluster.leader, group=c.cluster.raft_group, client=nc.client_id,
                   via=nc.node.name, live=sorted(live), created=str(c.created), position=position(c))
        return leader

    async def positions(self, nc, totals, live=NAMES):
        leaders = {name: await self.check(nc, name, n, n, HOLES[name], live)
                   for name, n in totals.items()}
        if self.program == "candidate":
            same(leaders[A], leaders[B])
        return leaders[A]

    async def put_one(self, nc, name, seq, duplicate=False):
        subject, body, headers = message(name, seq)
        ack = await nc.jetstream(timeout=5).publish(subject, body, headers=headers)
        same((ack.stream, ack.seq, bool(ack.duplicate)), (name, seq, duplicate))
        self.event("puback", via=nc.node.name, stream=name, seq=seq, duplicate=duplicate)

    async def bind_both(self, nc):
        js = nc.jetstream(timeout=5)
        return {name: await js.pull_subscribe(subject, stream=name, durable=DURABLE)
                for name, subject in SUBJECTS.items()}

    async def consume(self, nc, sub, name, seq):
        if seq != 1:
            await self.put_one(nc, name, seq)
        msg, = await sub.fetch(1, timeout=5)
        m = msg.metadata
        same((msg.subject, msg.data, msg.headers), message(name, seq))
        same((m.stream, m.consumer, m.sequence.stream, m.sequence.consumer,
              m.num_delivered, m.num_pending), (name, DURABLE, seq, seq, 1, 0))
        self.original(nc)
        self.event("fetch", via=nc.node.name, client=nc.client_id,
                   stream=name, seq=seq, subject=msg.reply)
        self.tokens[name, seq] = msg.reply
        if seq != HOLES[name]:
            await self.ack(nc, msg)

    async def kept(self, nc, totals):
        js = nc.jetstream(timeout=5)
        for name, n in totals.items():
            for i in sorted({1, HOLES[name], n // 2, n}):
                msg = await js.get_msg(name, seq=i)
                same(msg.seq, i)
                same((msg.subject, msg.data, msg.headers), message(name, i))
            self.event("retained", stream=name, count=n, via=nc.node.name)

    # Snapshot transfer and cold replay are checked against each actual disk.
    async def catch_up(self, lag, nc, start):
        live = [p for p in self.peers if p != lag]
        await self.positions(nc, LAST, NAMES - {lag.name})
        if self.program == "candidate":
            target = image(self, nc.node)[2]["through"]
            assert target > start["committed"]["index"] + 128
            await wait_cut(self, nc, live, target, self.tokens[A, 1])
            cuts = {self.cut(p, "compacted") for p in live}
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
            same({self.cut(lag, "installed", installed["applied"])}, cuts)
        await self.mesh("caught-up")
        reader = await self.connect(lag)
        await self.positions(reader, LAST)
        await self.kept(reader, LAST)
        return reader

    def cut(self, node, label, expected=None):
        import base64
        import hashlib
        data, state, view = image(self, node, label)
        if expected:
            same(data["cut"]["through"], expected)
        same(state["version"], 5)
        streams = state["state"]["streams"]
        same(set(streams), set(LAST))
        same([h["stream"] for h in state["history"]], sorted(LAST))
        for h in state["history"]:
            name = h["stream"]
            s = streams[name]
            n, hole = LAST[name], HOLES[name]
            same((s["seq"], len(s["messages"]), len(s["dedup"])), (n, n, n))
            same((list(s["consumers"]), h["name"], len(h["issued"])), ([DURABLE], DURABLE, n))
            c = s["consumers"][DURABLE]
            same((c["delivery"], c["cursor"], c["floor"], c["stream_floor"], list(c["pending"])),
                 (n, n, hole-1, hole-1, [str(hole)]))
            for i, ticket in enumerate(h["issued"], 1):
                same((ticket["seq"], ticket["attempt"], ticket["settled"] is None), (i, 1, i == hole))
                msg = s["messages"][str(i)]
                subject, payload, headers = message(name, i)
                same((msg["subject"], base64.b64decode(msg["data"], validate=True)), (subject, payload))
                lines = base64.b64decode(msg["headers"], validate=True).split(b"\r\n")
                for key, value in headers.items():
                    assert f"{key}: {value}".encode() in lines
                same(s["dedup"][headers["Nats-Msg-Id"]], [i, msg["time"]])
        digest = hashlib.sha256(json.dumps([streams, state["history"]], sort_keys=True).encode()).hexdigest()
        self.event("cut", name=node.name, digest=digest, log=data["cut"]["through"], **view)
        return digest

    async def minority(self, nc):
        # The two other processes have both exited. No client reconnect or
        # retry is allowed. The Go server can leave a request unanswered.
        assert all(p.status()["rc"] is not None for p in self.peers if p != nc.node)
        # v2.15.4 checks the 10 s lost-quorum interval every 10 s.
        # A request during detection may time out and commit after recovery.
        delay = 22 if self.program == "go" else 2
        await asyncio.sleep(delay)
        self.event("isolated", name=nc.node.name, seconds=delay)
        if self.program == "candidate":
            before = image(self, nc.node, "minority-before")[0]["committed"]
        for name in SUBJECTS:
            for kind, subject, body in [
                ("ack", self.tokens[name, HOLES[name]], b"+ACK"),
                ("publish", message(name, 1)[0], b"no-commit"),
                ("delete", f"$JS.API.STREAM.DELETE.{name}", b""),
            ]:
                try:
                    response = await nc.request(subject, body, timeout=5 if self.program == "candidate" else 2)
                except nats.errors.NoRespondersError:
                    outcome = "status-503"
                except nats.errors.TimeoutError:
                    if self.program != "go":
                        raise
                    outcome = "timeout"
                else:
                    assert kind != "ack", (name, kind, response)
                    v = json.loads(response.data)
                    assert not {"seq", "stream", "success"} & v.keys(), v
                    same((v["error"]["code"], v["error"]["err_code"]), (503, 10008))
                    outcome = "api-503"
                if self.program == "candidate":
                    same(outcome, "status-503" if kind == "ack" else "api-503")
                self.original(nc)
                self.event("minority", name=name, via=nc.node.name, kind=kind, outcome=outcome)
        if self.program == "candidate":
            same(image(self, nc.node, "minority-after")[0]["committed"], before)
            self.event("unchanged_commit", node=nc.node.name, committed=before)

    async def restart(self, totals, killed=None):
        assert all(p.status()["rc"] is not None for p in self.peers)
        if self.program == "candidate":
            for p in self.peers:
                label = "cold" if killed else "deleted"
                p.validate(label, True, trace=True)
                data, _, _ = image(self, p, label)
                p.start()
                r = await observe(p, "pre_network_replay")
                same((r["applied"], r["committed"], r["snapshot"], r["voters"]),
                     (data["committed"], data["committed"], data["cut"]["through"], [1, 2, 3]))
                assert "ESTAB" not in p.status(label)["sockets"]
                same(set(r["streams"]), set(totals))
                for name, count in (LAST if p.name == killed else totals).items():
                    s = r["streams"][name]
                    c = s["consumers"][DURABLE]
                    same((s["last_seq"], c["delivered"], c["ack_floor"], c["num_ack_pending"],
                          c["num_pending"]), (count, [count]*2, [HOLES[name]-1]*2, 1, 0))
                self.event("pre_network", stage=label, name=p.name, record=r)
                p.stop()
        else:
            self.ids.clear()  # Go creates a fresh process identity on every restart.
        for p in self.peers:
            p.start()
        await self.mesh("all-original" if killed else "after-delete")
        return await self.connect(self.peers[0])

    async def absent(self, nc):
        js = nc.jetstream(timeout=5)

        async def missing():
            try:
                await js.stream_info(A)
            except NotFoundError as e:
                same(e.err_code, 10059)
                return True
            return False

        await self.eventually(missing, bool, "deleted " + A)
        self.event("absent", stream=A, via=nc.node.name)

    # Keep the same follower TLS session across the leader kill.
    async def exercise(self):
        clients = await self.fresh()
        leader = await self.check(clients["B"], A, 1, 0, None)
        other, late = sorted(NAMES - {leader})
        lag = self.nodes[late]
        await clients[late].close()
        lag.stop()
        start = image(self, lag, "stopped")[0] if self.program == "candidate" else None
        await self.mesh("lagging", NAMES - {late})
        nc = clients[other]
        # The stopped voter can have led a different Go stream or consumer.
        # Only retry metadata reads while waiting for every group to elect.
        for name in SUBJECTS:
            await self.check(nc, name, 1, 0, None, NAMES - {late})
        subs = await self.bind_both(nc)
        for seq in range(1, max(LAST.values())+1):
            for name in SUBJECTS:
                if seq <= LAST[name]:
                    await self.consume(nc, subs[name], name, seq)
        for name in SUBJECTS:
            await self.put_one(nc, name, LAST[name], duplicate=True)
        clients[late] = await self.catch_up(lag, nc, start)
        old = await self.positions(nc, LAST)
        live = NAMES - {old}
        sessions = {k: await self.bind_both(clients[k]) for k in sorted(live)}
        await clients[old].close()
        self.nodes[old].stop(kill=True)
        self.event("killed", name=old, pid=self.nodes[old].pid)
        await self.mesh("survivors", live)
        new = await self.positions(clients[sorted(live)[0]], LAST, live)
        follower, = live - {new}
        nc = clients[follower]
        totals = {name: n+1 for name, n in LAST.items()}
        for name, n in totals.items():
            await self.duplicate(nc, self.tokens[name, 1])
            await self.consume(nc, sessions[follower][name], name, n)
        same(await self.positions(nc, totals, live), new)
        await self.kept(nc, totals)
        self.original(nc)
        self.event("resumed", before=old, after=new, via=follower, client=nc.client_id,
                   reconnects=nc.stats["reconnects"])
        await nc.close()
        self.nodes[follower].stop()
        await self.minority(clients[new])
        await clients[new].close()
        self.nodes[new].stop()

        nc = await self.restart(totals, old)
        await self.positions(nc, totals)
        await self.kept(nc, totals)
        for name in SUBJECTS:
            await self.put_one(nc, name, totals[name], duplicate=True)
        await self.duplicate(nc, self.tokens[A, HOLES[A]], step="resolve_first")
        a, b = totals[A], totals[B]
        await self.check(nc, A, a, a, None)
        await self.check(nc, B, b, b, HOLES[B])
        # A waiting pull on ORDERS must not inflate RETURNS.num_waiting.
        waiter = asyncio.create_task(nc.request(f"$JS.API.CONSUMER.MSG.NEXT.{A}.{DURABLE}",
            b'{"batch":1,"expires":15000000000}', timeout=18))
        try:
            await self.check(nc, A, a, a, None, waiting=1)
            await self.check(nc, B, b, b, HOLES[B])
            same(await nc.jetstream(timeout=5).delete_stream(A), True)
            ended = await waiter
            same((ended.headers["Status"], ended.data, ended.reply), ("409", b"", ""))
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        self.event("deleted", name=A, waiter=409)
        await self.absent(nc)
        await self.check(nc, B, b, b, HOLES[B])
        await self.kept(nc, {B: b})
        b += 1
        sub = await nc.jetstream(timeout=5).pull_subscribe(SUBJECTS[B], durable=DURABLE, stream=B)
        await self.consume(nc, sub, B, b)
        await self.check(nc, B, b, b, HOLES[B])
        await nc.close()
        for p in self.peers:
            p.stop()
        nc = await self.restart({B: b})
        await self.check(nc, B, b, b, HOLES[B])
        await self.absent(nc)
        await self.kept(nc, {B: b})
        await self.duplicate(nc, self.tokens[B, HOLES[B]], step="resolve_second")
        await self.check(nc, B, b, b, None)
        await nc.close()
        for p in self.peers:
            if self.program == "candidate":
                image(self, p, "final")
            p.stop()
        self.event("complete", removed=A, survivor=B, count=b, floor=b)


async def run(args):
    routes = controller()
    args.out.mkdir(mode=0o700)
    async with contextlib.AsyncExitStack() as stack:
        lab = Multi(stack, args.out, args.program, sha(args.binary), args.keygen)
        lab.event("driver", program=args.program, sha256=sha(args.binary),
                  client=version("nats-py"), kernel=list(os.uname()),
                  boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                  uid=os.getuid(), routes=routes, keygen=sha(args.keygen))
        try:
            await lab.exercise()
        except Exception:
            (args.out / "failure.log").write_text(traceback.format_exc())
            raise
        lab.event("passed", program=args.program)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("program", choices=("go", "candidate"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("keygen", type=Path)
    parser.add_argument("out", type=Path)
    asyncio.run(run(parser.parse_args()))
