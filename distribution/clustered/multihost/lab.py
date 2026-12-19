# SPDX-License-Identifier: Apache-2.0
"""Controller for four disposable Linux guests. Only broker traffic uses the LAN."""
import asyncio
import base64
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import select
import ssl
import subprocess
import sys
import tempfile
import time
import tty
import zlib

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from consumer_fixture import Capture, Lab, NAMES, record, same, sha

GO_SHA256 = "abd2b2b1086993e1e36dfa50a666745603c99e5911e89fe834b8b451d4b047b2"


def unpack(s):
    return zlib.decompress(base64.b64decode(s, validate=True))


def openssl(cwd, *args):
    return subprocess.run(["openssl", *args], cwd=cwd, capture_output=True,
                          timeout=10, check=True).stdout


def authority(cwd):
    openssl(cwd, "req", "-x509", "-nodes", "-newkey", "ec", "-pkeyopt",
            "ec_paramgen_curve:P-256", "-subj", "/CN=isolated-fixture",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-days", "1",
            "-keyout", "ca.key", "-out", "ca.pem")


def certificate(cwd, name, ip, service=False):
    openssl(cwd, "req", "-nodes", "-newkey", "ec", "-pkeyopt",
            "ec_paramgen_curve:P-256", "-subj", f"/CN={name}",
            "-keyout", name + ".key", "-out", name + ".csr")
    san = f"IP:{ip}" + (",DNS:r3.test" if service else "")
    (cwd / "ext").write_text(f"subjectAltName={san}\nkeyUsage=critical,digitalSignature\n"
                              "basicConstraints=critical,CA:FALSE\n"
                              "extendedKeyUsage=serverAuth,clientAuth\n")
    openssl(cwd, "x509", "-req", "-in", name + ".csr", "-days", "1", "-extfile", "ext",
            "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-out", name + ".pem")
    return hashlib.sha256(openssl(cwd, "x509", "-in", name + ".pem", "-outform", "DER")).hexdigest()


class Peer:
    client = 4222
    route = 6222

    def __init__(self, stack, out, i):
        self.name = "ABC"[i-1]
        self.ip = f"10.77.0.{11*i}"
        self.out = out
        self.serial = os.open(f"/dev/hvc{i}", os.O_RDWR | os.O_NONBLOCK)
        stack.callback(os.close, self.serial)
        tty.setraw(self.serial)
        self.seq = 0
        self.inventory = self.call("hello")
        info = self.inventory
        record(out / "guests.jsonl", node=self.name, **info)
        same((info["ip"], info["uid"], info["gid"], info["home"], info["worker"]),
             (self.ip, 1100+i*101, 1100+i*101, f"/home/node-{i}", sha(HERE / "worker.py")))
        same(info["uname"][0], "Linux")
        assert int(info["random"]) >= 128 and "/dev/vda" in info["volume"]
        same([(a["local"], a["prefixlen"]) for d in info["interfaces"] if d["ifname"] != "lo"
              for a in d["addr_info"]], [(self.ip, 24)])
        same([r["dst"] for r in info["routes"]], ["10.77.0.0/24"])

    def call(self, action, **args):
        self.seq += 1
        deadline = time.monotonic() + 40
        command = dict(seq=self.seq, action=action, args=args)
        data = bytearray()
        total = None
        try:
            while total is None or len(data) < total:
                part = self.fragment(command, deadline)
                same((part["seq"], part["offset"]), (self.seq, len(data)))
                if total is None:
                    total = part["total"]
                    assert 0 < total <= 32*1024*1024
                same(part["total"], total)
                chunk = base64.b64decode(part["chunk"], validate=True)
                assert 0 < len(chunk) <= 1200
                data.extend(chunk)
                command = dict(seq=self.seq, action="next", offset=len(data))
            same(len(data), total)
            return json.loads(data)
        except Exception as error:
            record(self.out / "control-errors.jsonl", node=self.name, seq=self.seq, action=action,
                   progress=len(data), total=total, failure=type(error).__name__)
            raise

    def fragment(self, command, deadline):
        wire = (json.dumps(command, separators=(",", ":")) + "\n").encode()
        assert len(wire) < 128*1024
        action = command["action"]
        response = bytearray()
        while not response.endswith(b"\n"):
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError((self.name, action, self.seq, len(wire), len(response)))
            rd, wr, _ = select.select([self.serial], [self.serial] if wire else [], [], left)
            if wr:
                written = os.write(self.serial, wire[:2048])
                assert written
                wire = wire[written:]
            if rd:
                chunk = os.read(self.serial, 65536)
                assert chunk
                response.extend(chunk)
                assert len(response) <= 8192
        frame = json.loads(response)
        if "error" in frame:
            raise RuntimeError((self.name, action, frame["error"]))
        return frame

    def prepare(self, program, expected, temp, keygen, service=False):
        details = self.call("new", program=program)
        record(self.out / "guests.jsonl", node=self.name, **details)
        self.expected = expected
        same(details["sha256"], expected)
        self.store = details["store"]
        self.directory = details["directory"]
        self.cmd = [self.directory + "/nats-server", "-c", self.directory + "/server.conf"]
        same(details["argv"], self.cmd)
        digest = certificate(temp, self.name, self.ip, service)
        pub = subprocess.check_output([keygen, "--new-local-key", temp / (self.name + ".seed")],
                                      timeout=10, text=True).strip()
        assert re.fullmatch(r"N[A-Z2-7]{55}", pub)
        self.identity = dict(name=self.name, key=pub, cert_sha256=digest,
                             listen=f"{self.ip}:{self.route}", client=f"{self.ip}:{self.client}")

    def config(self, nodes, token, private_tls=True):
        routes = ",".join(f'"nats-route://{p.ip}:{p.route}"' for p in nodes if p is not self)
        d = self.directory
        files = (f'cert_file: "{d}/cert.pem", key_file: "{d}/key.pem", '
                 f'ca_file: "{d}/ca.pem", min_version: "1.3"')
        client = f"tls {{ {files} }}" if private_tls else ""
        route = f"tls {{ {files}, verify: true }}" if private_tls else ""
        return f'''server_name: {self.name}
listen: "{self.ip}:{self.client}"
authorization {{ token: "{token}" }}
jetstream {{ store_dir: "{d}/store" }}
{client}
cluster {{
    name: triple
    listen: "{self.ip}:{self.route}"
    routes: [{routes}]
    pool_size: -1
    compression: off
    no_advertise: true
    {route}
}}
'''

    def provision(self, nodes, program, token, temp):
        self.conf = self.config(nodes, token)
        (self.out / (self.name + ".conf")).write_text(self.conf.replace(token, "REDACTED"))
        self.manifest = dict(version=3, cluster="triple", members=[p.identity for p in nodes])
        (self.out / (self.name + ".json")).write_text(json.dumps(self.manifest, indent=2))
        files = {"server.conf": self.conf, "cert.pem": (temp / (self.name + ".pem")).read_text(),
                 "key.pem": (temp / (self.name + ".key")).read_text(),
                 "ca.pem": (temp / "ca.pem").read_text()}
        if program != "go":
            files["server.conf.r3.seed"] = (temp / (self.name + ".seed")).read_text()
            files["server.conf.r3.json"] = json.dumps(self.manifest)
            if program == "candidate":
                files["server.conf.r3.seed.init"] = self.identity["key"] + "\n"
        self.call("files", **files)

    def validate(self, label, ok, trace=False, *, fault=None, serve=False):
        if fault:
            result = self.call("invalid-disk", fault=fault, serve=serve)
        else:
            result = self.call("validate", trace=trace, serve=serve)
        data = result.pop("trace")
        record(self.out / "validation.jsonl", node=self.name, label=label, **result)
        if trace or fault:
            assert data
            raw = unpack(data)
            assert b"execve(" in raw and b"server.conf" in raw and b"openat(" in raw
            (self.out / f"{self.name}-{label}.strace").write_bytes(raw)
            forbidden = re.compile(rb"\b(bind|connect|listen|creat|mkdir(at)?|rename(at2?)?|"
                                   rb"unlink(at)?|truncate|ftruncate|link(at)?|symlink(at)?|"
                                   rb"chmod|fchmod(at)?|rmdir|fsync|fdatasync)\(|"
                                   rb"O_(CREAT|WRONLY|RDWR|TRUNC|APPEND|TMPFILE)")
            changes = [line for line in raw.splitlines() if forbidden.search(line)]
            assert not changes, changes[:4]
        assert result["unchanged"] and (result["rc"] == 0) == ok, (label, result)
        assert 0 <= result["rc"] < 126
        return result["output"].strip()

    def logs(self):
        return unpack(self.call("logs"))

    def save_logs(self):
        (self.out / f"{self.name}.log").write_bytes(self.logs())

    def status(self, label=None):
        st = self.call("status")
        if label:
            record(self.out / "sockets.jsonl", stage=label, node=self.name, **st)
        same(st["boot"], self.inventory["boot"])
        return st

    def start(self):
        result = self.call("start")
        record(self.out / "processes.jsonl", node=self.name, action="start", **result)
        same((result["argv"], result["boot"], result["store"], result["exe"]),
             (self.cmd, self.inventory["boot"], self.store, self.expected))
        self.pid = result["pid"]
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            st = self.status()
            if st["rc"] is not None:
                raise RuntimeError((self.name, st, self.logs()[-600:]))
            endpoints = [line.split()[3] for line in st["sockets"].splitlines()
                         if line.startswith("LISTEN")]
            if sorted(endpoints) == sorted([f"{self.ip}:{p}" for p in (self.client, self.route)]):
                return
            time.sleep(.05)
        raise TimeoutError((self.name, st))

    def stop(self, kill=False):
        action = "kill" if kill else "stop"
        reply = self.call(action)
        record(self.out / "processes.jsonl", node=self.name, action=action, **reply)
        same((reply["pid"], reply["rc"]), (self.pid, -9 if kill else 0))
        assert "LISTEN" not in reply["state"]["sockets"]
        self.save_logs()


class Cluster(Lab):
    def __init__(self, stack, out, program, digest, keygen, *, service=False, client_ports=None):
        self.stack, self.out, self.program = stack, out, program
        self.temp = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.connections = {}
        self.sessions = {}
        self.created = None
        self.high_water = (0, 0, 0, 0)
        self.token = secrets.token_hex(32)
        self.nodes = {}
        if program == "go":
            same(GO_SHA256, digest)
        authority(self.temp)
        for i in range(1, 4):
            p = Peer(stack, out, i)
            if client_ports:
                p.client = client_ports[i-1]
            self.nodes[p.name] = p
            stack.callback(p.call, "release")
            p.prepare(program, digest, self.temp, keygen, service)
            stack.callback(p.save_logs)
        self.peers = list(self.nodes.values())
        same(len({p.inventory["boot"] for p in self.peers}
                 | {Path("/proc/sys/kernel/random/boot_id").read_text().strip()}), 4)
        for p in self.peers:
            p.provision(self.peers, program, self.token, self.temp)
        self.context = ssl.create_default_context(cafile=self.temp / "ca.pem")
        self.context.minimum_version = ssl.TLSVersion.TLSv1_3
        self.ids = {}

    async def connect(self, node):
        nc = Capture(node, self.out / "wire.jsonl")
        await nc.connect(f"tls://{node.ip}:{node.client}", allow_reconnect=False,
                         dont_randomize=True, connect_timeout=4, token=self.token,
                         tls=self.context)
        self.stack.push_async_callback(nc.close)
        self.connections[nc] = nc.client_id
        # nats-py is pinned. Confirm the actual TLS session and both endpoints,
        # then require this same session object on every continuity check.
        writer = nc._transport._io_writer
        tls = writer.get_extra_info("ssl_object")
        source = writer.get_extra_info("sockname")
        same(source[0], "10.77.0.1")
        same(writer.get_extra_info("peername"), (node.ip, node.client))
        same(tls.version(), "TLSv1.3")
        pin = hashlib.sha256(tls.getpeercert(binary_form=True)).hexdigest()
        same(pin, node.identity["cert_sha256"])
        self.sessions[nc] = tls, source
        self.original(nc)
        info = nc._server_info
        same(info["server_name"], node.name)
        assert info["tls_required"] and info["auth_required"]
        assert not info.get("connect_urls"), info.get("connect_urls")
        ident = info["server_id"]
        assert nc.client_id is not None
        if self.program == "candidate":
            same(ident, node.identity["key"])
        same(ident, self.ids.setdefault(node.name, ident))
        self.event("connect", name=node.name, ip=node.ip, client=nc.client_id,
                   server_id=ident, version=info["version"], tls=tls.version(),
                   source=source, peer_certificate=pin)
        return nc

    def original(self, nc):
        super().original(nc)
        same(nc.connected_url.hostname, nc.node.ip)
        tls, source = self.sessions[nc]
        writer = nc._transport._io_writer
        assert writer.get_extra_info("ssl_object") is tls
        same(writer.get_extra_info("sockname"), source)
        same(writer.get_extra_info("peername"), (nc.node.ip, nc.node.client))

    @staticmethod
    def routes(peers, label=None):
        # Pair both endpoints of each observed ESTAB, including ephemeral ports.
        all_edges = set()
        complete = True
        for node in peers:
            st = node.status(label)
            same((st["pid"], st["rc"]), (node.pid, None))
            for line in st["sockets"].splitlines():
                if not line.startswith("ESTAB"):
                    continue
                src, dst = line.split()[3:5]
                if not (src.endswith(":6222") or dst.endswith(":6222")):
                    continue
                same(src.split(":")[0], node.ip)
                assert dst.split(":")[0] in {p.ip for p in peers if p is not node}, dst
                owners = set(re.findall(r"pid=(\d+),", line))
                if not owners:
                    # Kernel ESTAB can precede accept. No owner means no proof yet.
                    complete = False
                    continue
                same(owners, {str(node.pid)})
                all_edges.add((src, dst))
        matched = {(src.split(":")[0], dst.split(":")[0]) for src, dst in all_edges
                   if (dst, src) in all_edges}
        expected = {(p.ip, q.ip) for p in peers for q in peers if p != q}
        return complete and matched == expected and len(all_edges) == len(expected)

    async def mesh(self, label, names=NAMES):
        peers = [self.nodes[k] for k in sorted(names)]
        async def live():
            return self.routes(peers, label + "-probe")
        await self.eventually(live, bool, label + " sockets", timeout=20)
        assert self.routes(peers, label)
        self.event("routed", stage=label, peers=[p.ip for p in peers])

    async def core(self, left, right):
        assert left.node is not right.node
        sub = await right.subscribe("core.cross")
        await right.flush()
        for i in range(50):
            body = f"cross-{i}".encode()
            await left.publish("core.cross", body)
            await left.flush()
            try:
                msg = await sub.next_msg(timeout=.2)
                same(msg.data, body)
                self.event("core", sender=left.node.name, receiver=right.node.name, data=body.decode())
                return
            except asyncio.TimeoutError:
                pass
        raise AssertionError("no Core delivery across VMs")

    async def boot(self, *, delayed=False):
        from consumer_fixture import STREAM, SUBJECT, DURABLE, StorageType, NotFoundError, consumer_config
        clients = {}
        if delayed:
            from guards import core_and_unavailable
            # Only A may propose the initial membership. B and C can route
            # Core but cannot elect themselves into a fresh group.
            for name in ("C", "B"):
                node = self.nodes[name]
                node.start()
                clients[name] = await self.connect(node)
            await self.mesh("before-initializer", {"B", "C"})
            await self.core(clients["C"], clients["B"])
            for nc in clients.values():
                await core_and_unavailable(self, nc, "no-initializer")
            self.nodes["A"].start()
        else:
            for node in self.peers:
                node.start()
        await self.mesh("initial")
        if self.program == "go":
            async def meta():
                return [p.name for p in self.peers if re.search(
                    b"Self is new JetStream cluster metadata leader|JetStream cluster new metadata leader:",
                    p.logs())]
            await self.eventually(meta, lambda names: set(names) == NAMES, "Go metadata")

        async def missing(js):
            try:
                await js.stream_info(STREAM)
            except NotFoundError as exc:
                same(exc.err_code, 10059)
                return True
            raise AssertionError("stream already present")

        for p in self.peers:
            if p.name not in clients:
                clients[p.name] = await self.connect(p)
            nc = clients[p.name]
            self.original(nc)
            js = nc.jetstream(timeout=5)
            await self.eventually(lambda: missing(js), bool, f"fresh {p.name}")
        same(len(set(self.ids.values())), 3)
        await self.core(clients["B"], clients["C"])
        cfg = consumer_config()
        cfg.ack_wait = 600
        created = await js.add_stream(name=STREAM, subjects=[SUBJECT],
                                      storage=StorageType.FILE, num_replicas=3)
        same(created.config.num_replicas, 3)
        await self.stream(nc, 0, consumers=0)
        for seq in range(1, 6):
            await self.put(nc, seq)
        stream = await self.stream(nc, 5, consumers=0)
        consumer = await js.add_consumer(STREAM, config=cfg)
        same((consumer.name, consumer.config.num_replicas), (DURABLE, 3))
        self.created = consumer.created
        active = await self.info(nc, 0, 0, 0, 5)
        self.event("create", stream=stream.cluster.leader, consumer=active.cluster.leader,
                   replicas=consumer.config.num_replicas, created=str(consumer.created))
        await self.stream(nc, 5)
        return clients, stream.cluster.leader, active.cluster.leader


def check_validation(lab, live):
    for p in lab.peers:
        p.call("files", **{"server.conf": p.config(lab.peers, lab.token, private_tls=False)})
        plain = p.validate("plain", lab.program == "go", trace=lab.program == "candidate")
        p.call("files", **{"server.conf": p.conf})
        secure = p.validate("secure", live, trace=lab.program != "go")
        lab.event("config", name=p.name, program=lab.program, plain=plain, secure=secure)


async def oracle(lab):
    clients, leader, durable = await lab.boot()
    follower = sorted(NAMES - {leader, durable})[0]
    nc = clients[follower]
    sub = await lab.bind(nc)
    for i in (1, 2, 3):
        msg = await lab.fetch(nc, sub, i)
        if i != 2:
            await lab.ack(nc, msg)
        else:
            hole = msg
    await lab.info(nc, 3, 1, 1, 2)
    await clients[leader].close()
    lab.nodes[leader].stop(kill=True)
    live = NAMES - {leader}
    info = await lab.stream(nc, 5, live)
    assert info.cluster.leader != leader
    await lab.info(nc, 3, 1, 1, 2, live)
    await lab.ack(nc, hole)
    await lab.put(nc, 6)
    for i in (4, 5, 6):
        await lab.ack(nc, await lab.fetch(nc, sub, i, total=6))
    await lab.info(nc, 6, 6, 0, 0, live)
    lab.event("failover", before=leader, after=info.cluster.leader, via=follower,
              reconnects=nc.stats["reconnects"], client=nc.client_id)
    lab.nodes[leader].start()
    await lab.mesh("rejoin")
    await lab.stream(nc, 6)
    await lab.info(nc, 6, 6, 0, 0)
    for c in clients.values():
        await c.close()
    for p in lab.peers:
        p.stop()


def controller():
    from importlib.metadata import version
    if (sys.platform != "linux" or not __debug__ or os.geteuid() != 1000
            or "nats_vm=0" not in Path("/proc/cmdline").read_text().split()
            or not all(Path(f"/dev/hvc{i}").is_char_device() for i in (1, 2, 3))):
        raise SystemExit(77)
    routes = json.loads(subprocess.check_output(["ip", "-j", "-4", "route"], timeout=5))
    same([(r["dst"], r["dev"], r["prefsrc"]) for r in routes],
         [("10.77.0.0/24", "eth0", "10.77.0.1")])
    same(version("nats-py"), "2.17.0")
    os.umask(0o077)
    return routes


async def run(args):
    from importlib.metadata import version
    routes = controller()
    args.out.mkdir(mode=0o700)
    async with contextlib.AsyncExitStack() as stack:
        lab = Cluster(stack, args.out, args.program, sha(args.binary), args.keygen)
        lab.event("driver", program=args.program, sha256=sha(args.binary),
                  client=version("nats-py"), kernel=list(os.uname()),
                  boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                  uid=os.getuid(), routes=routes, keygen=sha(args.keygen))
        try:
            check_validation(lab, args.program != "previous")
            if args.partition:
                assert args.program == "candidate" and not args.guard
                from partition import partition
                await partition(lab)
            elif args.guard:
                assert args.program == "candidate"
                from guards import preflight, separate
                preflight(lab)
                await separate(lab, args.guard)
            elif args.program == "go":
                await oracle(lab)
            elif args.program == "candidate":
                from verify_private import exercise
                from guards import used_disk
                await exercise(lab)
                used_disk(lab)
        except Exception:
            import traceback
            (args.out / "failure.log").write_text(traceback.format_exc())
            raise
        lab.event("passed", program=args.program)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("program", choices=("go", "previous", "candidate"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("keygen", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--guard", choices=("renewed-cert", "roster"))
    parser.add_argument("--partition", action="store_true")
    asyncio.run(run(parser.parse_args()))
