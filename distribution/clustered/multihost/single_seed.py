# SPDX-License-Identifier: Apache-2.0
"""The official client owns discovery, dialing, TLS, and subscription replay."""
import asyncio
import copy
import json
import re
import ssl
import sys

from lab import Capture, NAMES, record, same
from consumer_fixture import (DURABLE, STREAM, SUBJECT, NotFoundError, StorageType,
                              consumer_config)


class Client(Capture):
    def __init__(self, lab, seed):
        super().__init__(seed, lab.out / "wire.jsonl")
        self.lab = lab
        self.history = lab.out / "client.jsonl"
        self.disconnected = asyncio.Event()
        self.resumed = asyncio.Event()
        self.closed = asyncio.Event()
        self.updates = []
        self.errors = []
        self.dials = []
        self.lookups = []

    def observe(self, event, args):
        if event == "socket.connect":
            host, port = args[1]
            self.dials.append(f"{host}:{port}")
            record(self.history, event="tcp", endpoint=self.dials[-1])
        elif event == "socket.getaddrinfo":
            self.lookups.append(str(args[0]))
            record(self.history, event="lookup", host=self.lookups[-1])

    async def _process_info(self, info, initial_connection=False):
        # nats-py strips untrusted URLs from the pre-upgrade plaintext INFO.
        # Observe its actual input and resulting pool without editing either.
        await super()._process_info(info, initial_connection)
        writer = self._transport._io_writer
        tls = writer.get_extra_info("ssl_object")
        data = dict(initial=initial_connection, tls=tls.version() if tls else None,
                    info=info, pool=[u.geturl() for u in self.servers],
                    discovered=[u.netloc for u in self.discovered_servers])
        record(self.history, event="info", **data)
        self.updates.append(data)

    async def on_error(self, error):
        self.errors.append(error)
        record(self.history, event="error", kind=type(error).__name__,
               code=getattr(error, "verify_code", None))

    async def on_disconnect(self):
        record(self.history, event="disconnect")
        self.disconnected.set()

    async def on_reconnect(self):
        record(self.history, event="reconnect", endpoint=self.connected_url.geturl())
        self.resumed.set()

    async def on_close(self):
        record(self.history, event="closed")
        self.closed.set()

    async def on_discovered(self):
        record(self.history, event="discovered", pool=[u.geturl() for u in self.servers])

    def capture_session(self, node, generation):
        writer = self._transport._io_writer
        tls = self.lab.check_tls(writer, node)
        source = writer.get_extra_info("sockname")
        same(self._server_info["server_name"], node.name)
        same(self.connected_url.geturl(), "tls://" + node.identity["client"])
        assert self._server_info["tls_required"] and self._server_info["auth_required"]
        server = self._server_info["server_id"]
        if self.lab.program == "candidate":
            same(server, node.identity["key"])
        if generation:
            assert tls is not self.session and server != self.server
        self.node = node  # Capture trace label only.
        self.session, self.server, self.generation = tls, server, generation
        self.check_session()
        # Pair this client socket with the actual process on the voter.
        endpoint = node.identity["client"]
        observed = node.status(f"session-{generation}")
        same((observed["pid"], observed["rc"]), (node.pid, None))
        owners = [re.findall(r"pid=(\d+),", line) for line in observed["sockets"].splitlines()
                  if line.startswith("ESTAB") and line.split()[3:5] ==
                  [endpoint, f"{source[0]}:{source[1]}"]]
        same(owners, [[str(node.pid)]])
        assert tls.server_hostname in ("r3.test", node.ip)
        if generation:
            same(tls.server_hostname, "r3.test")
        self.lab.event("session", generation=generation, server_id=server,
                       name=node.name, client=self.client_id, peer=endpoint,
                       source=source, pid=node.pid, cert=node.identity["cert_sha256"],
                       tls=tls.version(), sni=tls.server_hostname, reused=tls.session_reused)
        assert not tls.session_reused

    def check_session(self):
        assert self.is_connected and self.client_id is not None
        same(self.stats["reconnects"], self.generation)
        assert self.lab.check_tls(self._transport._io_writer, self.node) is self.session

    async def update(self, expected, since=0):
        async with asyncio.timeout(12):
            while True:
                if any(row["tls"] == "TLSv1.3" and not row["initial"]
                       and set(row["info"].get("connect_urls", [])) == expected
                       for row in self.updates[since:]):
                    break
                await asyncio.sleep(.03)

    async def advertised(self, expected):
        await self.flush()
        await self.update(expected)
        same({u.geturl() for u in self.servers},
             {"tls://" + u for u in expected | {self.node.identity["client"]}})
        same({u.netloc for u in self.discovered_servers}, expected - {self.node.identity["client"]})
        if expected:
            assert any(row["tls"] == "TLSv1.3" and set(row["discovered"]) ==
                       expected - {self.node.identity["client"]} for row in self.updates)
        self.check_session()
        self.lab.event("before-kill", pool=[u.geturl() for u in self.servers],
                       advertised=sorted(expected), dials=self.dials, lookups=self.lookups)


async def core(nc, sub, value):
    # Same subscription object and sid. No resubscribe in the test.
    assert nc._subs[sub._id] is sub
    await nc.publish(sub.subject, value)
    await nc.flush()
    msg = await sub.next_msg(timeout=3)
    same((msg.data, msg.subject), (value, sub.subject))
    nc.check_session()
    nc.lab.event("core", value=value.decode(), sid=sub._id, via=nc.node.name)


async def prepare(lab, nc):
    if lab.program == "go":
        async def elected():
            return {p.name for p in lab.peers if re.search(
                b"Self is new JetStream cluster metadata leader|JetStream cluster new metadata leader:",
                p.logs())}
        await lab.eventually(elected, lambda seen: seen == NAMES, "Go metadata")
    js = nc.jetstream(timeout=5)

    async def missing():
        try:
            await js.stream_info(STREAM)
        except NotFoundError as exc:
            same(exc.err_code, 10059)
            return True
        raise AssertionError("non-empty fixture")

    await lab.eventually(missing, bool, "fresh")
    await js.add_stream(name=STREAM, subjects=[SUBJECT], storage=StorageType.FILE, num_replicas=3)
    await lab.stream(nc, 0, consumers=0)
    for seq in range(1, 6):
        await lab.put(nc, seq)
    cfg = consumer_config()
    cfg.ack_wait = 600
    created = await js.add_consumer(STREAM, config=cfg)
    same((created.name, created.config.num_replicas), (DURABLE, 3))
    lab.created = created.created
    await lab.stream(nc, 5)
    await lab.info(nc, 0, 0, 0, 5)
    pull = await lab.bind(nc)
    await lab.ack(nc, await lab.fetch(nc, pull, 1))
    hole = await lab.fetch(nc, pull, 2)
    await lab.ack(nc, await lab.fetch(nc, pull, 3))
    await lab.info(nc, 3, 1, 1, 2)
    return pull, hole


async def cycle(lab, nc, c):
    # With two voters still serving, withdraw C, restart it on the same
    # disk with discovery off, then opt back in. nats-py retains old URLs.
    pair = lab.allowed - {c.identity["client"]}
    since = len(nc.updates)
    c.stop()
    await nc.update(pair, since)
    await lab.stream(nc, 5, {"A", "B"})
    hidden = c.conf.replace("no_advertise: false", "no_advertise: true")
    assert hidden != c.conf
    c.call("files", **{"server.conf": hidden})
    c.validate("off", True, trace=lab.program == "candidate")
    c.start()
    await lab.mesh("rejoined-off")
    await lab.stream(nc, 5)
    await nc.flush()
    for row in nc.updates[since:]:
        same(set(row["info"].get("connect_urls", [])), pair)
    cached = {u.netloc for u in nc.servers}
    same(cached, lab.allowed)
    lab.event("withdrawn", urls=sorted(pair), cached=sorted(cached))
    c.stop()
    await lab.stream(nc, 5, {"A", "B"})
    c.call("files", **{"server.conf": c.conf})
    c.validate("on", True, trace=lab.program == "candidate")
    since = len(nc.updates)
    c.start()
    await lab.mesh("rejoined-on")
    await nc.update(lab.allowed, since)
    await lab.stream(nc, 5)
    await lab.info(nc, 3, 1, 1, 2)
    lab.event("restored", urls=sorted(lab.allowed))


async def split_roster(lab, nc, b):
    from guards import core_and_unavailable
    # Both members agree on their own credentials and on each other. Only
    # the offline third member's client port differs in B's private roster.
    divergent = copy.deepcopy(b.manifest)
    divergent["members"][2]["client"] = "10.77.0.33:4229"
    (lab.out / "B-divergent.json").write_text(json.dumps(divergent, indent=2))
    b.call("files", **{"server.conf.r3.json": json.dumps(divergent)})
    b.validate("independent", True, trace=True)
    b.start()
    await asyncio.sleep(3.5)
    for p in (nc.node, b):
        state = p.status("split")
        same((state["pid"], state["rc"]), (p.pid, None))
    await core_and_unavailable(lab, nc, "split")


async def exercise(lab, case):
    seed, b, c = lab.peers
    only = seed.identity["client"]
    success = case in ("joined", "late-join", "restart")
    seed.start()
    if case == "joined":
        b.start()
        c.start()
        await lab.mesh("initial")
    nc = Client(lab, seed)
    lab.stack.push_async_callback(nc.close)
    # r3.test is the service SAN, never a dial address or resolver input.
    sys.addaudithook(nc.observe)
    lab.event("seed", servers=["tls://" + only])
    await nc.connect(servers=["tls://" + only], token=lab.token, tls=lab.context,
                     tls_hostname=None if case == "ip-only" else "r3.test",
                     dont_randomize=True, allow_reconnect=True,
                     max_reconnect_attempts=3, reconnect_time_wait=.1, connect_timeout=4,
                     disconnected_cb=nc.on_disconnect, reconnected_cb=nc.on_reconnect,
                     closed_cb=nc.on_close, error_cb=nc.on_error,
                     discovered_server_cb=nc.on_discovered)
    nc.capture_session(seed, 0)
    await nc.flush()
    first = nc.updates[0]
    same((first["initial"], first["pool"], first["discovered"], first["tls"]),
         (True, ["tls://" + only], [], None))
    assert not first["info"].get("connect_urls")
    sub = await nc.subscribe("core.resume")
    await core(nc, sub, b"before")
    if case == "split-roster":
        await split_roster(lab, nc, b)
    elif case not in ("alone", "joined"):
        same(nc.discovered_servers, [])
        b.start()
        c.start()
        await lab.mesh("initial")
    if success:
        pull, hole = await prepare(lab, nc)
    if case == "restart":
        await cycle(lab, nc, c)
    expected = set() if case in ("suppressed", "alone", "split-roster") else lab.allowed
    await nc.advertised(expected)
    same((nc.dials, nc.lookups), ([only], []))
    assert not nc.disconnected.is_set() and not nc.errors
    seed.stop(kill=True)
    await asyncio.wait_for(nc.disconnected.wait(), 8)
    if not success:
        await asyncio.wait_for(nc.closed.wait(), 18)
        assert not nc.resumed.is_set() and nc.is_closed
        same(nc.stats["reconnects"], 0)
        failures = [e for e in nc.errors if isinstance(e, ssl.SSLCertVerificationError)]
        if case == "ip-only":
            same(set(nc.dials), lab.allowed)
            assert failures and all(e.verify_code == 64 for e in failures)
        else:
            same(set(nc.dials), {only})
            assert not failures
        lab.event("no-reconnect", dials=nc.dials, verification_failures=len(failures))
    else:
        await asyncio.wait_for(nc.resumed.wait(), 15)
        endpoint = nc.connected_url.netloc
        assert endpoint in expected - {only}
        survivor, = [p for p in (b, c) if p.identity["client"] == endpoint]
        nc.capture_session(survivor, 1)
        same({v for v in nc.dials if v != only}, {endpoint})
        await core(nc, sub, b"after")
        live = NAMES - {seed.name}
        await lab.stream(nc, 5, live)
        await lab.info(nc, 3, 1, 1, 2, live)
        await lab.ack(nc, hole)
        await lab.info(nc, 3, 3, 0, 2, live)
        await lab.put(nc, 6)
        for seq in (4, 5, 6):
            await lab.ack(nc, await lab.fetch(nc, pull, seq, total=6))
        await lab.stream(nc, 6, live)
        await lab.info(nc, 6, 6, 0, 0, live)
        lab.event("resumed", dials=nc.dials, reconnects=nc.stats["reconnects"],
                  seed=only, survivor=endpoint, core_sid=sub._id)
        await nc.close()
    same(nc.lookups, [])
    for row in nc.updates:
        urls = row["info"].get("connect_urls", [])
        lab.check_urls(urls, lab.urls[row["info"]["server_name"]], expected)
        assert not urls or row["tls"] == "TLSv1.3"
    if case != "alone":
        b.stop()
        if case != "split-roster":
            c.stop()
