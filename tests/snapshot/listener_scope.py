#!/usr/bin/env python3
"""Local integration tests for explicit WebSocket authority and transport features."""
import argparse
import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import sys
import tempfile

import aiohttp
import nats

ROOT = Path(__file__).resolve().parents[2]
TRANSPORT = ROOT / "crates" / "nats-rust-transports" / "tests"
sys.path.insert(0, str(TRANSPORT))
sys.path.insert(0, str(ROOT / "parity"))
from config_effects import ORACLE_SHA, digest
from wire import LOCAL, ports, run, same, check
from ws_extensions import application, trace_headers
from public_api import begin, read_back, record_time, seed, snapshot, subscription_barrier, upload


@asynccontextmanager
async def connect(url, **kwargs):
    client = await nats.connect(url, allow_reconnect=False, connect_timeout=3, **kwargs)
    try:
        yield client
    finally:
        await client.close()


def endpoints(exe, path, top, ws_setting):
    tcp, ws = ports(2)
    config = f"""
    {top}
    websocket {{
        listen: "{LOCAL}:{ws}"
        no_tls: true
        headers {{ "X-Scope": "independent" }}
        compression: true
        {ws_setting}
    }}
    """
    return (run(exe, config=config, directory=path, client_port=tcp),
            f"nats://{LOCAL}:{tcp}", f"ws://{LOCAL}:{ws}/nats")


async def transfer(exe, path):
    top = """
    authorization { token: "plain-fixture" }
    jetstream { store_dir: "./standalone" }
    """
    server, tcp, ws = endpoints(exe, path, top, 'authorization { token: "ws-fixture" }')
    with server:
        async with connect(tcp, token="plain-fixture") as native:
            headers = []
            async with aiohttp.ClientSession(trace_configs=[trace_headers(headers)]) as session:
                async with session.ws_connect(ws, compress=15) as sock:
                    hello = headers[-1]
                    same(hello.get("X-Scope"), "independent")
                    check(bool(sock.compress), "missing negotiated compression")
                    params = {x.strip() for x in hello["Sec-WebSocket-Extensions"].split(";")}
                    same(params, {"permessage-deflate", "server_no_context_takeover",
                                  "client_no_context_takeover"})
                    await application(sock, native, "ws-fixture")
            async with connect(ws, token="ws-fixture") as web:
                await seed(native, with_consumer=True, trailing_gap=True)
                timestamp = await record_time(native, 4)
                meta, image, _ = await snapshot(native, "BACKUP", receiver=web)
                check(await native.jetstream().delete_stream("BACKUP"), "fixture stream removal")
                result = await upload(web, await begin(web, meta), image)
                check("error" not in result, "standalone restoration failed")
                await read_back(native, True, trailing_gap=True, time_from=timestamp)
    return {"compression_exchange": True, "separate_credentials": True,
            "ws_archive_receiver_and_uploader": True, "tcp_reader": True,
            "durable_ack_floor": 1, "pending_at_restore": 1,
            "hole_skipped": 4, "next_sequence": 17}


async def scoped_guest(exe, path):
    top = """
    accounts {
      SYS {}
      A {
        users: [
          { user: "ws-reader", pass: "ws-fixture", allowed_connection_types: ["WEBSOCKET"] }
          { user: "src-a", pass: "sender-fixture", clients: ["STANDARD"] }
        ]
      }
      B { users: [{ user: "src-b", pass: "sender-fixture", clients: ["STANDARD"] }] }
    }
    system_account: SYS
    """
    server, tcp, ws = endpoints(exe, path, top, 'no_auth_user: "ws-reader"')
    with server:
        async with (connect(ws) as guest,
                    connect(tcp, user="src-a", password="sender-fixture") as a,
                    connect(tcp, user="src-b", password="sender-fixture") as b):
            identity = json.loads((await guest.request("$SYS.REQ.USER.INFO", b"{}", timeout=3)).data)
            same(identity["data"]["account"], "A", "guest identity")
            sub = await guest.subscribe("shared.topic")
            await subscription_barrier(guest)
            await b.publish("shared.topic", b"unrelated-scope")
            await subscription_barrier(b)
            await a.publish("shared.topic", b"first")
            await a.publish("shared.topic", b"second")
            received = [await sub.next_msg(timeout=2) for _ in range(2)]
            same([m.data for m in received], [b"first", b"second"], "account delivery")
            await subscription_barrier(guest)
            same(sub.pending_msgs, 0, "stray messages")
    return {"resolved_account": "A", "isolated_deliveries": 2}


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, required=True)
    p.add_argument("--rust", type=Path)
    p.add_argument("--report", type=Path, required=True)
    a = p.parse_args()
    check(__debug__, "run without -O: the WebSocket helper contains assertions")
    paths = {"go": a.go.resolve(strict=True)}
    same(digest(paths["go"]), ORACLE_SHA, "pinned Go release")
    if a.rust:
        paths["rust"] = a.rust.resolve(strict=True)
        check(digest(paths["rust"]) != ORACLE_SHA, "duplicate reference")
    files = [Path(__file__).resolve(), Path(__file__).with_name("public_api.py").resolve(),
             TRANSPORT / "ws_extensions.py", TRANSPORT / "client_interop.py",
             ROOT / "parity" / "wire.py", ROOT / "parity" / "config_effects.py"]
    report = {"scripts": {str(f.relative_to(ROOT)): digest(f) for f in files}}
    for label, exe in paths.items():
        outcomes = {}
        report[label] = {"sha256": digest(exe), "observations": outcomes}
        for test in (transfer, scoped_guest):
            with tempfile.TemporaryDirectory() as d:
                async with asyncio.timeout(30):
                    outcomes[test.__name__] = await test(exe, Path(d))
                print(label, test.__name__, "PASS", flush=True)
        same(digest(exe), report[label]["sha256"], "unchanged executable")
    if a.rust:
        same(report["rust"]["observations"], report["go"]["observations"])
    a.report.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
