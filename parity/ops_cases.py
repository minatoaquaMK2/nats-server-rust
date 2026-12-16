"""Operational checkpoints with deterministic, loopback-only fixtures."""
from __future__ import annotations
import json
import re
import signal
import socket
import subprocess
import tempfile
import time
from http.client import HTTPConnection
from pathlib import Path

from wire import LOCAL, TIMEOUT, Message as M, Wire, check, enc, ports, publish, run, same


def command(exe, *args, directory=None):
    cmd = [str(exe), *args]
    with tempfile.TemporaryDirectory() as d:
        proc = subprocess.run(cmd, cwd=directory or d, timeout=TIMEOUT, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True)
        return proc.returncode, proc.stdout, proc.stderr


def http(clients, target, expected=200):
    con = HTTPConnection(LOCAL, clients.http_port, timeout=TIMEOUT)
    try:
        con.request("GET", target)
        resp = con.getresponse()
        data = resp.read()
        same(resp.status, expected, f"{target} HTTP status: {data[:100]!r}")
        return json.loads(data)
    finally:
        con.close()


def fields(d, *names):
    return {k: d[k] for k in names}


def auth_ok(exe, args, opts):
    with run(exe, args=args) as clients:
        c = clients(**opts)
        same(c.info.get("auth_required"), True)
        return same(c.flush(b"SUB mine 1\r\n" + publish("mine", b"yes")), [M("mine", "1", body=b"yes")])


def either_side(exe, path):
    """A valid and an invalid reload. Compare exit-code behavior, never the temporary paths."""
    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "config.conf"
        alt = Path(d) / "next.conf"
        f.write_text('host: "127.0.0.1"\nport: 4422\nmax_payload: 4096\n')
        alt.write_text('host: "127.0.0.1"\nport: ' + str(path) + '\nmax_payload: 8192\n')
        r, _, _ = command(exe, "-t", "-c", str(f), "--test_reload", str(alt))
        return same(r, 0 if path == 4422 else 3)


def install(case):
    @case("cli")
    def version(exe):
        out = []
        for flag in ("-v", "--version"):
            code, stdout, stderr = command(exe, flag)
            same(code, 0)
            combined = stdout + stderr
            check(re.search(r"v?\d+\.\d+\.\d+", combined), f"missing version in {combined!r}")
            out.append([code, bool(stdout), bool(stderr), "nats-server" in combined])
        # Runtime versions/build metadata can legitimately differ; require recognizable shape.
        return out

    @case("cli")
    def help_options(exe):
        code, stdout, stderr = command(exe, "--help")
        same(code, 0)
        check("Usage:" in stdout + stderr, "no usage banner")
        flags = sorted(set(re.findall(r"(?<!\S)(--?[A-Za-z_]+)\b", stdout + stderr)))
        check(len(flags) >= 5, "help is missing flags")
        return flags

    @case("cli")
    def config_check(exe):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "server.conf"
            f.write_text('server_name: example\nhost: "127.0.0.1"\nport: 4444\nmax_payload: 65536\n')
            code, stdout, stderr = command(exe, "-c", str(f), "-t")
            same(code, 0)
            check("is valid" in stdout + stderr, "no validation confirmation")
            return {"exit": code, "digest": re.findall(r"sha256:[a-f0-9]{64}", stdout + stderr),
                    "path": str(f) in stdout + stderr}

    @case("cli")
    def config_unknown_key(exe):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "bad.conf"
            f.write_text('server_name: valid\nnot_a_config_option: true\n')
            code, stdout, stderr = command(exe, "-c", str(f), "-t")
            check(code != 0 and "not_a_config_option" in stdout + stderr, "silent or ignored unknown field")
            return code

    @case("cli")
    def reloadable(exe):
        return either_side(exe, 4422)

    @case("cli")
    def restart_required(exe):
        return either_side(exe, 4433)

    @case("cli")
    def pid_file(exe):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "server.pid"
            with run(exe, args=["-P", str(path)]) as clients:
                clients()
                same(int(path.read_text().strip()), clients.process.pid)
            return {"removed": not path.exists()}

    @case("cli")
    def ports_file(exe):
        with tempfile.TemporaryDirectory() as d:
            with run(exe, args=["--ports_file_dir", d]) as clients:
                clients()
                path = Path(d) / f"{exe.name}_{clients.process.pid}.ports"
                until = time.monotonic() + TIMEOUT
                while not path.exists() and time.monotonic() < until:
                    time.sleep(0.02)
                data = json.loads(path.read_text())
                same(data["nats"], [f"nats://{LOCAL}:{clients.port}"])
            return {"removed": not path.exists()}

    @case("config")
    def precedence(exe):
        config = 'server_name: conf\nmax_payload: 4096\nmax_control_line: 1024\n'
        with run(exe, args=["--name", "flag"], config=config) as clients:
            info = clients().info
            return same(fields(info, "server_name", "max_payload"), {"server_name": "flag", "max_payload": 4096})

    @case("config")
    def include(exe):
        with tempfile.TemporaryDirectory() as d:
            Path(d, "base.conf").write_text('max_payload: 8192\n')
            config = 'include base.conf\nserver_name: fromfile\n'
            with run(exe, config=config, directory=d) as clients:
                return same(fields(clients().info, "server_name", "max_payload"),
                            {"server_name": "fromfile", "max_payload": 8192})

    @case("config")
    def reload_sighup(exe):
        with run(exe, config='max_payload: 8192\n') as clients:
            existing = clients()
            same(existing.info["max_payload"], 8192)
            (clients.root / "parity.conf").write_text("max_payload: 16384\n")
            clients.process.send_signal(signal.SIGHUP)
            until = time.monotonic() + TIMEOUT
            while time.monotonic() < until:
                with clients() as c:
                    if c.info["max_payload"] == 16384:
                        return same(existing.flush(), [], "live connection survives reload")
                time.sleep(0.04)
            raise TimeoutError("configuration was not reloaded")

    @case("config")
    def subject_mapping(exe):
        with run(exe, config='mappings { "orders.>" : "events.>" }\n') as clients:
            c = clients()
            got = c.flush(b"SUB events.> e\r\nSUB orders.> o\r\n" + publish("orders.a.b", b"mapped"))
            return same(got, [M("events.a.b", "e", body=b"mapped")])

    @case("auth")
    def user_pass(exe):
        return auth_ok(exe, ["--user", "local", "--pass", "test-fixture"],
                       {"user": "local", "pass": "test-fixture"})

    @case("auth")
    def token(exe):
        return auth_ok(exe, ["--auth", "test-token"], {"auth_token": "test-token"})

    @case("auth")
    def required(exe):
        # A single anonymous attempt against the test server, configured to require authentication.
        with run(exe, config='authorization { token: "test-token" }\n') as clients:
            with Wire(socket.create_connection((LOCAL, clients.port), timeout=TIMEOUT)) as c:
                same(c.info.get("auth_required"), True)
                c.send(b'CONNECT {"verbose":false}\r\nPING\r\n')
                error = c.event()
                check(isinstance(error, bytes) and error.startswith(b"-ERR"), "anonymous access not rejected")
                return same(error, b"-ERR 'Authorization Violation'")

    @case("auth")
    def permissions(exe):
        config = '''authorization {
 users: [
  {user: local, password: "test-fixture", permissions: {publish: ["ok.>"], subscribe: ["ok.>"]}}
 ]
}
'''
        with run(exe, config=config) as clients:
            c = clients(user="local", **{"pass": "test-fixture"})
            same(c.flush(b"SUB ok.> 1\r\n" + publish("ok.a", b"ok")), [M("ok.a", "1", body=b"ok")])
            sub = c.flush(b"SUB private.> 2\r\n")
            pub = c.flush(publish("private.a", b"denied"))
            for err in (sub, pub):
                check(len(err) == 1 and b"Permissions Violation" in err[0], f"policy not enforced: {err!r}")
            return [sub, pub]

    @case("accounts")
    def isolation(exe):
        config = '''accounts {
 A: {users: [{user: clientA, password: testA}]}
 B: {users: [{user: clientB, password: testB}]}
}
'''
        with run(exe, config=config) as clients:
            a = clients(user="clientA", **{"pass": "testA"})
            b = clients(user="clientB", **{"pass": "testB"})
            same(a.flush(b"SUB shared 1\r\n"), [])
            same(b.flush(b"SUB shared 2\r\n" + publish("shared", b"b")), [M("shared", "2", body=b"b")])
            same(a.flush(publish("shared", b"a")), [M("shared", "1", body=b"a")])
            return same(b.flush(), [], "no crossing account boundary")

    @case("accounts")
    def stream_import(exe):
        config = '''accounts {
 A: {users: [{user: clientA, password: testA}], exports: [{stream: "feed.>"}]}
 B: {users: [{user: clientB, password: testB}], imports: [{stream: {account: A, subject: "feed.>"}, prefix: "other"}]}
}
'''
        with run(exe, config=config) as clients:
            a = clients(user="clientA", **{"pass": "testA"})
            b = clients(user="clientB", **{"pass": "testB"})
            same(b.flush(b"SUB other.feed.> 2\r\n"), [])
            same(a.flush(publish("feed.price", b"42")), [])
            return same(b.event(), M("other.feed.price", "2", body=b"42"))

    @case("accounts")
    def service_import(exe):
        config = '''accounts {
 A: {users: [{user: clientA, password: testA}], exports: [{service: "answer"}]}
 B: {users: [{user: clientB, password: testB}], imports: [{service: {account: A, subject: "answer"}, to: "remote.answer"}]}
}
'''
        with run(exe, config=config) as clients:
            a = clients(user="clientA", **{"pass": "testA"})
            b = clients(user="clientB", **{"pass": "testB"})
            same(a.flush(b"SUB answer 1\r\n"), [])
            same(b.flush(b"SUB local.reply 2\r\n" + publish("remote.answer", b"?", "local.reply")), [])
            req = a.event()
            check(req.subject == "answer" and req.body == b"?" and req.reply, "missing routed request")
            a.send(publish(req.reply, b"42"))
            return same(b.event(), M("local.reply", "2", body=b"42"))

    @case("monitor")
    def healthz(exe):
        with run(exe, monitor=True) as clients:
            clients()
            return same(http(clients, "/healthz"), {"status": "ok"})

    @case("monitor")
    def varz(exe):
        with run(exe, monitor=True, args=["-n", "parity"]) as clients:
            c = clients()
            same(c.flush(b"SUB test 1\r\n" + publish("test", b"msg")), [M("test", "1", body=b"msg")])
            data = http(clients, "/varz")
            same(data["server_id"], c.info["server_id"])
            same(data["port"], clients.port)
            same(data["http_port"], clients.http_port)
            return same(fields(data, "server_name", "max_payload", "in_msgs", "out_msgs", "in_bytes", "out_bytes"),
                        dict(server_name="parity", max_payload=1048576, in_msgs=1, out_msgs=1, in_bytes=3, out_bytes=3))

    @case("monitor")
    def connz(exe):
        with run(exe, monitor=True) as clients:
            c = clients()
            same(c.flush(b"SUB a 1\r\nSUB b.* 2\r\n"), [])
            data = http(clients, "/connz?subs=1")
            row = next(x for x in data["connections"] if x["cid"] == c.info["client_id"])
            same(sorted(row["subscriptions_list"]), ["a", "b.*"])
            return same(fields(row, "name", "lang", "version", "subscriptions", "kind", "type"),
                        dict(name="parity-client", lang="parity", version="0.1", subscriptions=2, kind="Client", type="nats"))

    @case("monitor")
    def subsz(exe):
        with run(exe, monitor=True) as clients:
            c = clients()
            same(c.flush(b"SUB a 1\r\nSUB b.* 2\r\n"), [])
            rows = http(clients, "/subsz?subs=1")["subscriptions_list"]
            return same(sorted((r["sid"], r["subject"]) for r in rows if r["cid"] == c.info["client_id"]),
                        [("1", "a"), ("2", "b.*")])

    def simple_monitor(endpoint, names):
        def examine(exe):
            with run(exe, monitor=True) as clients:
                c = clients()
                value = http(clients, "/" + endpoint)
                same(value["server_id"], c.info["server_id"])
                result = fields(value, *names)
                if "accounts" in result and isinstance(result["accounts"], list):
                    result["accounts"].sort()
                return result
        examine.__name__ = endpoint
        case("monitor")(examine)

    simple_monitor("routez", ["num_routes", "routes"])
    simple_monitor("gatewayz", ["outbound_gateways", "inbound_gateways"])
    simple_monitor("leafz", ["leafnodes", "leafs"])
    simple_monitor("accountz", ["system_account", "accounts"])
    simple_monitor("jsz", ["disabled", "streams", "consumers", "messages", "bytes"])

    @case("monitor")
    def accstatz(exe):
        with run(exe, monitor=True) as clients:
            c = clients()
            same(c.flush(b"SUB foo 1\r\n" + publish("foo", b"count")), [M("foo", "1", body=b"count")])
            rows = http(clients, "/accstatz")["account_statz"]
            row = next(item for item in rows if item["acc"] == "$G")
            return same([fields(row[d], "msgs", "bytes") for d in ("sent", "received")],
                        [{"msgs": 1, "bytes": 5}] * 2)
