#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise legacy account defaults against real loopback brokers and nats-py."""
import argparse
import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory

import nats

GO = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
LOCAL = "127.0.0.1"
DEFAULT = 'default_js_domain: {"$G":"HUB"}\n'
NAMED = ('accounts { EAST {users: [{user: east}], mappings: {"orders.in":"orders.out"}}\n'
         '           WEST {users: [{user: west}]}\n'
         '           ORDINARY {users: [{user: ordinary}]} }\n'
         'default_js_domain: {EAST:"East1", WEST:"West2"}\n')
CASES = {
    "global": (DEFAULT, "HUB", False),
    "east_with_mapping": (NAMED + "no_auth_user: east\n", "East1", True),
    "west": (NAMED + "no_auth_user: west\n", "West2", False),
    "unspecified": (NAMED + "no_auth_user: ordinary\n", None, False),
    "explicit_global_map": (DEFAULT + 'mappings: {"orders.in":"orders.out"}\n', None, True),
    "empty_domain": ('default_js_domain: {"$G":""}\n', None, False),
    "empty_config": ("default_js_domain: {}\n", None, False),
    "reload_validation": None,
    "leaf_to_remote_domain": None,
    "leaf_remote_kv": None,
    "leaf_remote_object": None,
}


def need(ok, message):
    if not ok:
        raise AssertionError(message)


def digest(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def ports(count):
    held = []
    try:
        for _ in range(count):
            s = socket.socket()
            held.append(s)
            s.bind((LOCAL, 0))
        return [s.getsockname()[1] for s in held]
    finally:
        for s in held:
            s.close()


@asynccontextmanager
async def node(exe, root, name, port, config):
    folder = root / name
    folder.mkdir()
    conf = folder / "nats.conf"
    conf.write_text(f'listen: "{LOCAL}:{port}"\nserver_name: {name}\n' + config)
    log = folder / "node.log"
    with log.open("wb") as stream:
        child = subprocess.Popen([exe, "-c", str(conf)], cwd=folder,
                                 stdin=subprocess.DEVNULL, stdout=stream, stderr=stream)
    nc = None
    try:
        async with asyncio.timeout(5):
            while b"Server is ready" not in log.read_bytes():
                if child.poll() is not None:
                    raise RuntimeError(log.read_text(errors="replace").strip().splitlines()[-1])
                await asyncio.sleep(.02)
        nc = await nats.connect(f"nats://{LOCAL}:{port}", connect_timeout=1, allow_reconnect=False)
        await nc.flush(timeout=1)
        yield nc
        need(nc.is_connected and child.poll() is None, f"{name} connection interrupted")
    finally:
        try:
            if nc is not None:
                await nc.close()
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=3)


async def publication_case(exe, root, config, domain, other_mapping):
    # These are ordinary Core publications (no API simulator or stub replies).
    async with node(exe, root, "app", ports(1)[0], config) as nc:
        prefix = f"$JS.{domain}.API." if domain else "$JS.API."
        want = {
            "$JS.API.INFO": prefix + "INFO",
            "$JS.API.STREAM.INFO.T": prefix + "STREAM.INFO.T",
            "$KV.BUCKET.k.v": (prefix if domain else "") + "$KV.BUCKET.k.v",
            "$OBJ.FILES.C.x": (prefix if domain else "") + "$OBJ.FILES.C.x",
            "$JS.OTHER.API.INFO": "$JS.OTHER.API.INFO",
            "$JS.ACK.S.C.1": "$JS.ACK.S.C.1",
            "$JS.API": "$JS.API",
            "$KV": "$KV",
            "$OBJ": "$OBJ",
            "orders.in": "orders.out" if other_mapping else "orders.in",
            "orders.end": "orders.end",
        }
        warning = any("[WRN]" in line and "default_js_domain" in line
                      for line in (root / "app/node.log").read_text().splitlines())
        need(warning == (config != "default_js_domain: {}\n"), "unexpected domain warning")
        sub = await nc.subscribe(">")
        await nc.flush(timeout=1)
        for index, subject in enumerate(want):
            await nc.publish(subject, subject.encode(), headers={"Lab-Index": str(index)})
        await nc.flush(timeout=1)
        got = {}
        for index, key in enumerate(want):
            m = await sub.next_msg(timeout=1)
            need(m.data == key.encode() and m.headers.get("Lab-Index") == str(index),
                 "unexpected duplicate, order, headers or payload")
            got[key] = m.subject
        need(got == want and not sub.pending_msgs, f"mapped subjects differ: {got!r}")
        return {"deliveries": got, "headers": len(got), "legacy_warning": warning}


def reload_case(exe, root):
    a, b = root / "first.conf", root / "second.conf"
    result = {}
    for name, old, new, expected in [
        ("same", DEFAULT, DEFAULT + 'debug:true\n', 0),
        ("change", DEFAULT, DEFAULT.replace("HUB", "OTHER"), 3),
        ("added_empty", "", "default_js_domain: {}\n", 3),
        ("removed", DEFAULT, "", 3),
    ]:
        for path, text in ((a, old), (b, new)):
            path.write_text(f"listen: {LOCAL}:-1\n" + text)
        run = subprocess.run([exe, "-t", "-c", str(a), "--test_reload", str(b)], cwd=root,
                             capture_output=True, timeout=4)
        need(run.returncode == expected, f"{name}: {run.stderr.decode()[:160]}")
        result[name] = run.returncode
    return result


async def ready(js, expected):
    async with asyncio.timeout(6):
        while True:
            try:
                info = await js.account_info()
            except (nats.errors.TimeoutError, nats.js.errors.ServiceUnavailableError):
                await asyncio.sleep(.04)
                continue
            need(info.domain == "HUB" and info.streams == expected,
                 "unexpected JetStream domain or stream count")
            return info


async def tree_case(exe, go, root, case):
    # Both sides use identical pinned Go fixtures for the upstream domain and
    # intermediate Core-only node. Only the client-facing leaf is swapped.
    store_port, core_port, app_port, hub_leaf, core_leaf = ports(5)
    hub_config = ('jetstream {domain:"HUB", store_dir:"./js"}\n'
                  f'leafnodes {{listen:"{LOCAL}:{hub_leaf}", compression:off}}\n')
    branch_config = (f'leafnodes {{listen:"{LOCAL}:{core_leaf}", compression:off, '
                     f'remotes:[{{url:"nats://{LOCAL}:{hub_leaf}"}}]}}\n')
    app_config = DEFAULT + f'leafnodes {{remotes:[{{url:"nats://{LOCAL}:{core_leaf}"}}]}}\n'
    async with node(go, root, "store", store_port, hub_config) as hub:
        remote = hub.jetstream(domain="HUB", timeout=2)
        await remote.add_stream(name="LINES", subjects=["line.order"])
        async with node(go, root, "branch", core_port, branch_config) as branch:
            await ready(branch.jetstream(domain="HUB", timeout=.5), 1)
            async with node(exe, root, "app", app_port, app_config) as app:
                await ready(app.jetstream(domain="HUB", timeout=.5), 1)
                legacy = app.jetstream(timeout=2)
                info = await ready(legacy, 1)
                if case == "leaf_remote_kv":
                    kv = await legacy.create_key_value(bucket="SETTINGS")
                    rev = await kv.put("toggle", b"green")
                    actual = await kv.get("toggle")
                    persisted = await (await remote.key_value("SETTINGS")).get("toggle")
                    for entry in (actual, persisted):
                        need(entry.value == b"green" and entry.revision == rev == 1, "wrong KV content")
                    return {"bucket": "SETTINGS", "revision": rev, "app_value": actual.value.decode(),
                            "hub_value": persisted.value.decode()}
                if case == "leaf_remote_object":
                    objects = await legacy.create_object_store(bucket="DOC")
                    meta = await objects.put("fox", b"foxjump")
                    stored = await (await remote.object_store("DOC")).get("fox")
                    need(meta.size == 7 and stored.data == b"foxjump", "wrong object at hub")
                    return {"bucket": "DOC", "name": meta.name, "size": meta.size,
                            "hub_object": stored.data.decode()}
                before = await legacy.stream_info("LINES")
                need(before.state.messages == 0, "stream not fresh")
                ack = await legacy.publish("line.order", b"order-07")
                need((ack.stream, ack.seq, ack.domain) == ("LINES", 1, "HUB"), "wrong publication ACK")
                got = await legacy.get_msg("LINES", seq=1)
                stored = await remote.get_msg("LINES", seq=1)
                for m in (got, stored):
                    need((m.subject, m.seq, m.data) == ("line.order", 1, b"order-07"),
                         "remote stored content differs from app observation")
                need((await remote.stream_info("LINES")).state.messages == 1, "unexpected extra publication")
                return {"default_domain": info.domain, "explicit_domain": "HUB", "stream": ack.stream,
                        "sequence": ack.seq, "app_payload": got.data.decode(), "hub_payload": stored.data.decode()}


async def scenario(exe, go, root, case):
    if case.startswith("leaf_"):
        return await tree_case(exe, go, root, case)
    if case == "reload_validation":
        return reload_case(exe, root)
    return await publication_case(exe, root, *CASES[case])


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, required=True)
    p.add_argument("--rust", type=Path)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--repeat", type=int, default=1)
    a = p.parse_args()
    g = a.go.resolve(strict=True)
    r = a.rust.resolve(strict=True) if a.rust else None
    need(digest(g) == GO and (not r or digest(r) != GO) and version("nats-py") == "2.17.0"
         and not a.report.exists() and a.repeat > 0, "need pinned binaries/client and fresh report")
    report = {"go_sha256": GO, "rust_sha256": digest(r) if r else None,
              "nats_py": version("nats-py"), "fixture_sha256": digest(__file__), "rows": []}
    for turn in range(1, a.repeat + 1):
        for case in CASES:
            row = {"round": turn, "case": case}
            for label, binary in (("go", g), ("rust", r)):
                if not binary or "go_error" in row:
                    break
                try:
                    with TemporaryDirectory(prefix="nats-domain-") as d:
                        async with asyncio.timeout(25):
                            row[label] = await scenario(binary, g, Path(d), case)
                except Exception as e:
                    row[label + "_error"] = type(e).__name__ + ": " + str(e)[:200]
            row["status"] = ("ORACLE_ERROR" if "go_error" in row else "ORACLE_OK" if not r else
                             "CANDIDATE_ERROR" if "rust_error" in row else
                             "MATCH" if row["go"] == row["rust"] else "DIFFERENT")
            report["rows"].append(row)
            print(turn, case, row["status"], row.get("go_error", ""), row.get("rust_error", ""), flush=True)
    need(digest(g) == GO and (not r or digest(r) == report["rust_sha256"]), "changed binary")
    with a.report.open("x") as f:
        f.write(json.dumps(report, indent=2) + "\n")
    need(all(row["status"] in ("MATCH", "ORACLE_OK") for row in report["rows"]), "domain comparison failed")


if __name__ == "__main__":
    asyncio.run(main())
