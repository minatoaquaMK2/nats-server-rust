# SPDX-License-Identifier: Apache-2.0
"""Client INFO and single-seed reconnect on the isolated three-voter lab."""
import argparse
import asyncio
import contextlib
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import ssl

from lab import Cluster, NAMES, controller, record, same, sha

CLIENT_CASES = ("late-join", "joined", "suppressed", "alone", "ip-only",
                "split-roster", "restart")


def address(node):
    return f"{node.ip}:{node.client}"


def check_urls(urls, own, allowed):
    # Go places the local server first. Its remote map has no stable order.
    assert isinstance(urls, list) and all(isinstance(url, str) for url in urls)
    assert not urls or urls[0] == own
    assert len(urls) == len(set(urls)) and set(urls) <= allowed, (urls, allowed)


def check_tls(writer, node):
    same(writer.get_extra_info("peername"), (node.ip, node.client))
    same(writer.get_extra_info("sockname")[0], "10.77.0.1")
    tls = writer.get_extra_info("ssl_object")
    same(tls.version(), "TLSv1.3")
    same(tls.context.verify_mode, ssl.CERT_REQUIRED)
    assert tls.context.check_hostname
    pin = hashlib.sha256(tls.getpeercert(binary_form=True)).hexdigest()
    same(pin, node.identity["cert_sha256"])
    return tls


class Scenario(Cluster):
    check_tls = staticmethod(check_tls)
    check_urls = staticmethod(check_urls)

    def original(self, nc):
        # Existing Lab checks stay strict within each observed TLS generation.
        nc.check_session()

    def configure(self, case):
        self.tls = case != "plain"
        self.hidden = {"B"} if case == "mixed" else set()
        if case in ("hidden", "hidden-alias"):
            self.hidden = NAMES
        self.urls = {}
        for p in self.peers:
            text = p.config(self.peers, self.token, self.tls)
            flag = "no_advertise: true"
            assert flag in text
            if case in ("default", "plain"):
                text = text.replace(flag, "")
            elif p.name not in self.hidden:
                text = text.replace(flag, "no_advertise: false")
            url = address(p)
            if case in ("alias", "hidden-alias"):
                url = f"{p.ip}:4333"
                text = text.replace("pool_size:", f'advertise: "{p.ip}:{p.route}"\n    pool_size:')
            if case not in ("plain", "default", "hidden"):
                text += f'client_advertise: "{url}"\n'
            self.urls[p.name] = url
            p.conf = text
            p.call("files", **{"server.conf": text})
            (self.out / (p.name + ".conf")).write_text(text.replace(self.token, "REDACTED"))
            p.validate(case, True, trace=self.program != "go")
        self.allowed = {v for k, v in self.urls.items() if k not in self.hidden}

    def expected(self, via, live):
        if via in self.hidden:
            return set()
        return {self.urls[k] for k in live - self.hidden}


class Probe:
    """Record the plaintext greeting separately from messages after CONNECT."""
    def __init__(self, lab, node, tag, protocol=1):
        self.lab, self.node, self.tag, self.protocol = lab, node, tag, protocol
        self.identity = None

    async def line(self):
        raw = await asyncio.wait_for(self.reader.readline(), 8)
        assert raw.endswith(b"\r\n"), (self.tag, raw[:80])
        return raw[:-2]

    async def info(self, stage):
        line = await self.line()
        assert line.startswith(b"INFO "), (self.tag, stage, line[:120])
        info = json.loads(line[5:])
        p = self.node
        lab = self.lab
        tls = self.writer.get_extra_info("ssl_object")
        record(lab.out / "info.jsonl", tag=self.tag, phase=stage,
               tls=tls.version() if tls else None, info=info)
        same(bool(tls), lab.tls and stage != "greeting")
        same((info["server_name"], f'{info["host"]}:{info["port"]}',
              bool(info.get("tls_required")), info["auth_required"]),
             (p.name, lab.urls[p.name], lab.tls, True))
        if not self.identity:
            self.identity = info["server_id"], info["client_id"]
        same((info["server_id"], info["client_id"]), self.identity)
        if lab.program == "candidate":
            same(info["server_id"], p.identity["key"])
        else:
            same((info["version"], info["git_commit"]), ("2.15.4", "0045630"))
        urls = info.get("connect_urls", [])
        check_urls(urls, lab.urls[p.name], lab.allowed if p.name not in lab.hidden else set())
        same(bool(info.get("connect_info")), stage == "connect")
        return set(urls)

    async def open(self, expected):
        p = self.node
        self.reader, self.writer = await asyncio.open_connection(p.ip, p.client)
        self.lab.stack.callback(self.writer.close)
        same(await self.info("greeting"), expected)
        if self.lab.tls:
            await self.writer.start_tls(self.lab.context, server_hostname=p.ip,
                                        ssl_handshake_timeout=4)
            check_tls(self.writer, p)
        message = dict(protocol=self.protocol, verbose=True, pedantic=False,
                       auth_token=self.lab.token, lang="probe", version="1")
        self.writer.write(b"CONNECT " + json.dumps(message).encode() + b"\r\n")
        await self.writer.drain()
        same(await self.line(), b"+OK")
        return self

    async def ping(self, expected=None):
        self.writer.write(b"PING\r\n")
        await self.writer.drain()
        # Nothing may be queued ahead of this PONG on a legacy connection
        # or a connection whose first PING was held across a topology change.
        same(await self.line(), b"PONG")
        if expected is not None:
            same(await self.info("connect"), expected)

    async def change(self, expected, label):
        # A change to the JetStream readiness flag may also produce INFO.
        async with asyncio.timeout(12):
            while await self.info(label) != expected:
                pass


async def protocol(lab):
    a, b, c = lab.peers
    if lab.program == "candidate" and not lab.hidden:
        from guards import reject
        for label, changed in [
            ("omitted-client", a.conf.split("client_advertise:")[0]),
            ("omitted-switch", a.conf.replace("no_advertise: false", "")),
            ("different-port", a.conf.replace('client_advertise: "10.77.0.11:4222"',
                                              'client_advertise: "10.77.0.11:4229"')),
            ("advertised-route", a.conf.replace('client_advertise: "10.77.0.11:4222"',
                                                'client_advertise: "10.77.0.11:6222"')),
            ("duplicate-client", a.conf + 'client_advertise: "10.77.0.11:4222"\n'),
            ("no-route-verify", a.conf.replace("verify: true", "verify: false")),
        ]:
            assert changed != a.conf
            reject(a, label, "server.conf", changed, a.conf)
    a.start()
    first = await Probe(lab, a, "watch").open(set())
    await first.ping(set())
    late = await Probe(lab, a, "late").open(set())
    old = await Probe(lab, a, "protocol-0", 0).open(set())
    await old.ping()
    b.start()
    await lab.mesh("ab", set("AB"))
    pair = lab.expected("A", set("AB")) if "B" not in lab.hidden else set()
    if pair:
        await first.change(pair, "add-b")
    await late.ping(pair)
    await old.ping()
    c.start()
    await lab.mesh("abc")
    full = lab.expected("A", NAMES)
    if full:
        await first.change(full, "add-c")
    for p in lab.peers:
        expected = lab.expected(p.name, NAMES)
        fresh = await Probe(lab, p, "joined-" + p.name).open(expected)
        await fresh.ping(expected)
        fresh.writer.close()
    await old.ping()
    c.stop(kill=True)
    after = lab.expected("A", set("AB"))
    if full:
        await first.change(after, "drop-c")
    b.stop(kill=True)
    if pair:
        await first.change(lab.expected("A", {"A"}), "drop-b")
    await old.ping()
    last = await Probe(lab, a, "last").open(lab.expected("A", {"A"}))
    await last.ping(lab.expected("A", {"A"}))
    lab.event("protocol", pair=sorted(pair), full=sorted(full), after=sorted(after),
              final=sorted(lab.expected("A", {"A"})))
    a.stop()


async def run(args):
    routes = controller()
    if args.program == "candidate":
        assert args.case in ("hidden", "explicit", "mixed", *CLIENT_CASES)
    else:
        assert args.case != "split-roster"
    args.out.mkdir(mode=0o700)
    async with contextlib.AsyncExitStack() as stack:
        lab = Scenario(stack, args.out, args.program, sha(args.binary), args.keygen,
                       service=args.case != "ip-only",
                       client_ports=(4222, 4322, 4422) if args.case == "joined" else None)
        lab.event("driver", program=lab.program, case=args.case, sha256=sha(args.binary),
                  client=version("nats-py"), kernel=list(os.uname()),
                  boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                  uid=os.getuid(), routes=routes, keygen=sha(args.keygen))
        if args.case in CLIENT_CASES:
            from single_seed import exercise
            lab.configure("hidden" if args.case == "suppressed" else "explicit")
            await exercise(lab, args.case)
        else:
            lab.configure(args.case)
            await protocol(lab)
        lab.event("passed", case=args.case, program=args.program)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("program", choices=("go", "candidate"))
    parser.add_argument("case", choices=("plain", "default", "alias", "mixed", "hidden",
                                         "hidden-alias", "explicit", *CLIENT_CASES))
    parser.add_argument("binary", type=Path)
    parser.add_argument("keygen", type=Path)
    parser.add_argument("out", type=Path)
    asyncio.run(run(parser.parse_args()))
