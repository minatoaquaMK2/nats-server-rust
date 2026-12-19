# SPDX-License-Identifier: Apache-2.0
"""Stock three-node processes and an instrumented, unmodified nats-py protocol."""
import argparse
import asyncio
import base64
import contextlib
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import sys
import tempfile
import time

import nats
from nats.aio.client import Client
from nats.js.api import AckPolicy, ConsumerConfig, StorageType
from nats.js.errors import APIError, NotFoundError

import verify_staged as staged
from verify_staged import LOCAL, Node, ports, same
from fetch_oracle import COMMIT, ORACLE_SHA

STREAM, DURABLE, SUBJECT = "CASE", "WORK", "events.>"
NAMES = set("ABC")


def sha(path):
    with open(path, "rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def record(path, **event):
    with path.open("a") as log:
        print(json.dumps(dict(ns=time.monotonic_ns(), **event), sort_keys=True), file=log)


class Capture(Client):
    """Observe the official client's bytes without changing requests or responses."""

    def __init__(self, node, path):
        super().__init__()
        self.node, self.path = node, path
        self.sent_pull = asyncio.Event()

    def trace(self, direction, subject, reply, data, headers):
        def text(value):
            return value.decode() if isinstance(value, bytes) else value
        record(self.path, node=self.node.name, port=self.node.client, client=self.client_id,
               direction=direction, subject=text(subject), reply=text(reply), headers=text(headers),
               data=base64.b64encode(data).decode())

    async def _send_publish(self, subject, reply, payload, payload_size, headers):
        self.trace("out", subject, reply, payload, headers)
        await super()._send_publish(subject, reply, payload, payload_size, headers)
        if subject == f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}":
            self.sent_pull.set()

    async def _process_msg(self, sid, subject, reply, data, headers):
        self.trace("in", subject, reply, data, headers)
        await super()._process_msg(sid, subject, reply, data, headers)


class Lab:
    def __init__(self, root, stack, out, oracle):
        self.root, self.stack, self.out, self.oracle = root, stack, out, oracle
        self.home = root / "home"
        self.home.mkdir(mode=0o700)
        selected = ports(6)
        self.nodes = {}
        for index in range(3):
            node = Node(root, selected[index], selected[3:], index)
            stack.callback(node.close)
            node.config.write_text(f'host: "{LOCAL}"\nport: {node.client}\n' + node.config.read_text())
            node.cmd = [staged.SERVER, "-c", node.config]
            node.env = {"HOME": str(self.home), "PATH": os.defpath}
            self.nodes[node.name] = node
            (out / (node.name + ".conf")).write_bytes(node.config.read_bytes())
        self.connections = {}
        self.created = None
        self.high_water = (0, 0, 0, 0)

    def event(self, step, **data):
        record(self.out / "steps.jsonl", step=step, **data)
        print(step, json.dumps(data, sort_keys=True), flush=True)

    def start(self, node):
        ident = node.start()["server_id"]
        self.event("start", name=node.name, pid=node.proc.pid, argv=list(map(str, node.cmd)),
                   server=ident)
        return ident

    async def connect(self, node):
        nc = Capture(node, self.out / "wire.jsonl")
        await nc.connect(f"nats://{LOCAL}:{node.client}", allow_reconnect=False,
                         dont_randomize=True, connect_timeout=4)
        self.stack.push_async_callback(nc.close)
        same(nc.connected_url.port, node.client)
        assert nc.client_id is not None
        self.connections[nc] = nc.client_id
        return nc

    def original(self, nc):
        same((nc.is_connected, nc.connected_url.port, nc.client_id, nc.stats["reconnects"]),
             (True, nc.node.client, self.connections[nc], 0))

    async def eventually(self, query, accept, label, timeout=30):
        # Only repeat metadata reads. Never resubmit a pull, write, or ACK on timeout.
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                last = await query()
                if accept(last):
                    return last
            except (APIError, nats.errors.TimeoutError, nats.errors.NoRespondersError) as exc:
                last = exc
                self.event("metadata_retry", label=label, reason=repr(exc))
            await asyncio.sleep(0.12)
        raise AssertionError(f"{label} never converged: {last!r}")

    @staticmethod
    def current(info, live):
        cluster = info.cluster
        if not cluster or cluster.leader not in live or not cluster.replicas:
            return False
        replicas = {r.name for r in cluster.replicas if r.current and not r.offline}
        return (cluster.name == "triple" and len(cluster.replicas) == 2
                and {r.name for r in cluster.replicas} == NAMES - {cluster.leader}
                and replicas == live - {cluster.leader})

    async def stream(self, nc, last, live=NAMES, consumers=1):
        js = nc.jetstream(timeout=3)
        info = await self.eventually(lambda: js.stream_info(STREAM),
            lambda i: self.current(i, live) and i.state.last_seq == last
            and i.state.consumer_count == consumers, "stream")
        same((info.config.num_replicas, info.state.messages), (3, last))
        return info

    async def info(self, nc, delivered, floor, pending, remaining, live=NAMES,
                   *, stream_delivered=None, stream_floor=None):
        js = nc.jetstream(timeout=3)
        def position(i):
            return [i.delivered.consumer_seq, i.delivered.stream_seq,
                    i.ack_floor.consumer_seq, i.ack_floor.stream_seq,
                    i.num_ack_pending, i.num_pending]
        expected = [delivered, delivered if stream_delivered is None else stream_delivered,
                    floor, floor if stream_floor is None else stream_floor, pending, remaining]
        def observe(i):
            seen = position(i)[:4]
            assert all(x >= y for x, y in zip(seen, self.high_water)), (seen, self.high_water)
            assert seen[2] <= seen[0] and seen[3] <= seen[1], seen
            self.high_water = tuple(seen)
            return self.current(i, live) and position(i) == expected

        info = await self.eventually(lambda: js.consumer_info(STREAM, DURABLE),
                                     observe, "consumer")
        same((info.name, info.stream_name, info.config.num_replicas, info.config.ack_policy),
             (DURABLE, STREAM, 3, AckPolicy.EXPLICIT))
        same((info.config.durable_name, info.config.deliver_subject, info.num_waiting),
             (DURABLE, None, 0))
        if self.created is not None:
            same(info.created, self.created)
        self.created = info.created
        self.original(nc)
        self.event("consumer", via=nc.node.name, client=nc.client_id, leader=info.cluster.leader,
                   live=sorted(live), position=position(info), created=str(info.created))
        return info

    async def put(self, nc, seq):
        ack = await nc.jetstream(timeout=5).publish("events.a", body(seq), headers={"X-Seq": str(seq)})
        same((ack.stream, ack.seq), (STREAM, seq))

    async def setup(self, *, ack_wait=None):
        self.ids = {name: self.start(node) for name, node in self.nodes.items()}
        same(len(set(self.ids.values())), 3)
        # On Go the first metadata leader can return StreamNotFound before
        # the third placement peer is registered. Observe bootstrap on every
        # peer, then require the fresh-stream read through all three endpoints.
        if self.oracle:
            async def metagroup():
                seen = set()
                for name, node in self.nodes.items():
                    log = os.pread(node.log.fileno(), 2**20, 0)
                    if (b"Self is new JetStream cluster metadata leader" in log
                            or b"JetStream cluster new metadata leader:" in log):
                        seen.add(name)
                return seen
            await self.eventually(metagroup, lambda seen: seen == NAMES, "metadata election")
        async def missing(context):
            try:
                await context.stream_info(STREAM)
            except NotFoundError as exc:
                same(exc.err_code, 10059)
                return True
            raise AssertionError("stream existed on a new disk")

        for name in ("B", "C", "A"):
            nc = await self.connect(self.nodes[name])
            js = nc.jetstream(timeout=5)
            await self.eventually(lambda: missing(js), bool, f"fresh {name}")
            self.event("fresh", via=name)
            if name != "A":
                await nc.close()
        created = await js.add_stream(name=STREAM, subjects=[SUBJECT], storage=StorageType.FILE, num_replicas=3)
        same(created.config.num_replicas, 3)
        await self.stream(nc, 0, consumers=0)
        for seq in range(1, 6):
            await self.put(nc, seq)
        stream = await self.stream(nc, 5, consumers=0)
        config = consumer_config()
        if ack_wait is not None:
            config.ack_wait = ack_wait
        info = await js.add_consumer(STREAM, config=config)
        same((info.name, info.config.num_replicas), (DURABLE, 3))
        self.created = info.created
        self.event("create", via="A", stream_leader=stream.cluster.leader, name=info.name,
                   replicas=info.config.num_replicas, created=str(info.created))
        current = await self.info(nc, 0, 0, 0, 5)
        await self.stream(nc, 5)
        await nc.close()
        return current.cluster.leader

    async def bind(self, nc):
        return await nc.jetstream(timeout=5).pull_subscribe(SUBJECT, durable=DURABLE, stream=STREAM)

    async def fetch(self, nc, sub, seq, total=5):
        msg, = await sub.fetch(1, timeout=5)
        meta = msg.metadata
        same((msg.subject, msg.data, msg.headers.get("X-Seq")), ("events.a", body(seq), str(seq)))
        same((meta.stream, meta.consumer, meta.num_delivered, meta.num_pending),
             (STREAM, DURABLE, 1, total - seq))
        same((meta.sequence.stream, meta.sequence.consumer), (seq, seq))
        self.original(nc)
        self.event("fetch", via=nc.node.name, client=nc.client_id, seq=seq, reply=msg.reply)
        return msg

    async def ack(self, nc, msg):
        response = await msg.ack_sync(timeout=5)
        same((response.data, response.headers, response.reply), (b"", None, ""))
        self.original(nc)
        self.event("ack_sync", via=nc.node.name, client=nc.client_id, subject=msg.reply)

    async def duplicate(self, nc, reply, *, step="duplicate_ack"):
        response = await nc.request(reply, b"+ACK", timeout=5)
        same((response.data, response.headers, response.reply), (b"", None, ""))
        self.original(nc)
        self.event(step, via=nc.node.name, client=nc.client_id, subject=reply)


def consumer_config():
    return ConsumerConfig(name=DURABLE, durable_name=DURABLE, num_replicas=3,
                          ack_policy=AckPolicy.EXPLICIT)


def body(seq):
    return b"\x00\xff\r\n" + str(seq).encode()


async def probe(lab):
    leader = await lab.setup()
    follower = next(n for name, n in lab.nodes.items() if name != leader)
    nc = await lab.connect(follower)
    sub = await lab.bind(nc)
    one = await lab.fetch(nc, sub, 1)
    await lab.info(nc, 1, 0, 1, 4)
    await lab.ack(nc, one)
    await lab.info(nc, 1, 1, 0, 4)
    await lab.duplicate(nc, one.reply)
    await lab.info(nc, 1, 1, 0, 4)
    two = await lab.fetch(nc, sub, 2)
    three = await lab.fetch(nc, sub, 3)
    await lab.ack(nc, three)
    await lab.info(nc, 3, 1, 1, 2)
    await lab.ack(nc, two)
    await lab.info(nc, 3, 3, 0, 2)
    await lab.duplicate(nc, two.reply)
    await lab.info(nc, 3, 3, 0, 2)
    for seq in (4, 5):
        await lab.ack(nc, await lab.fetch(nc, sub, seq))
    await lab.info(nc, 5, 5, 0, 0)
    subject = f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{DURABLE}"
    empty = await nc.request(subject, b'{"batch":1,"no_wait":true}', timeout=4)
    same((empty.headers["Status"], empty.data, empty.reply), ("404", b"", ""))
    timeout = await nc.request(subject, b'{"batch":1,"expires":250000000}', timeout=4)
    same((timeout.headers["Status"], timeout.headers.get("Nats-Pending-Messages"),
          timeout.headers.get("Nats-Pending-Bytes"), timeout.data, timeout.reply),
         ("408", "1", "0", b"", ""))
    lab.event("empty", immediate=empty.headers, expired=timeout.headers)
    # Fetch before publish to the same server. A blocking ingress worker cannot
    # process the intervening metadata read and the publish that wakes this pull.
    nc.sent_pull.clear()
    pending = asyncio.create_task(lab.fetch(nc, sub, 6, total=6))
    try:
        await asyncio.wait_for(nc.sent_pull.wait(), timeout=2)
        await nc.flush(timeout=3)
        view = await nc.jetstream(timeout=3).consumer_info(STREAM, DURABLE)
        same((view.delivered.consumer_seq, view.ack_floor.consumer_seq), (5, 5))
        if not lab.oracle:
            same(view.num_waiting, 1)
        assert not pending.done()
        lab.event("waiting", via=nc.node.name, client=nc.client_id, count=view.num_waiting)
        await lab.put(nc, 6)
        await lab.ack(nc, await pending)
    finally:
        if not pending.done():
            pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)
    await lab.info(nc, 6, 6, 0, 0)


async def run(args, scenario):
    staged.SERVER = args.server.resolve(strict=True)
    digest = sha(staged.SERVER)
    if args.oracle:
        same(digest, ORACLE_SHA)
    else:
        assert digest != ORACLE_SHA
    same(version("nats-py"), "2.17.0")
    args.out.mkdir()
    async with contextlib.AsyncExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        lab = Lab(root, stack, args.out, args.oracle)
        lab.event("begin", scenario=scenario.__name__, oracle=args.oracle, sha256=digest,
                  nats_py=version("nats-py"), reference=COMMIT, fixture=sha(__file__))
        try:
            await asyncio.wait_for(scenario(lab), timeout=175)
            for nc in lab.connections:
                await nc.close()
            for node in lab.nodes.values():
                if node.proc.poll() is None:
                    node.stop()
            same(list(root.rglob("jetstream-rust")), [])
            lab.event("PASS", scenario=scenario.__name__)
        finally:
            for node in lab.nodes.values():
                (args.out / (node.name + ".log")).write_bytes(os.pread(node.log.fileno(), 2**20, 0))


def main(scenario):
    if not __debug__:
        raise SystemExit("assertions must be enabled")
    if sys.platform != "linux":
        sys.exit(77)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--oracle", action="store_true", help="verify the fixed Go test binary")
    asyncio.run(run(parser.parse_args(), scenario))


if __name__ == "__main__":
    main(probe)
