#!/usr/bin/env python3
"""Strict Rust-only policy guards with valid local configuration and clients."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import tempfile

from listener_auth import (
    GLOBAL, GLOBAL_TOKEN, GLOBAL_USERS, HOST, MQTT_OVERRIDE, MQTT_TOKEN,
    broker, make_config, mqtt_client, mqtt_wire,
)
from persistent_interop import Wire, field


async def scope_boundary(exe, path):
    name = "probe-93"
    topic = "auth/persisted"
    payload = b"existing inherited-authority session"
    async with broker(exe, path, GLOBAL_TOKEN) as addr:
        async with mqtt_wire(addr["mqtt"], GLOBAL.token, name) as peer:
            await peer.sub(topic, 1)
        async with mqtt_wire(addr["mqtt"], GLOBAL.token, "publisher", clean=True) as pub:
            await pub.publish(topic, payload, 1)
    # A configuration migration does not silently grant the new listener-only
    # authority access to a historical inherited-policy session.
    async with broker(exe, path, GLOBAL_TOKEN, "", MQTT_OVERRIDE) as addr:
        await mqtt_client(addr["mqtt"], MQTT_TOKEN, False, 93)  # clean replacement refused
        reader, writer = await asyncio.open_connection(HOST, addr["mqtt"])
        try:
            wire = Wire(reader, writer)
            await wire.send(0x10, field("MQTT") + b"\x04\xc0\x00\x00" + field(name)
                            + field("client") + field(MQTT_TOKEN.token))
            await wire.expect(0x20, b"\x00\x05")
            assert not await asyncio.wait_for(reader.read(1), 3)
        finally:
            writer.close()
            await writer.wait_closed()
        await mqtt_client(addr["mqtt"], MQTT_TOKEN, True, 94)  # positive same config
    async with broker(exe, path, GLOBAL_TOKEN) as addr:
        async with mqtt_wire(addr["mqtt"], GLOBAL.token, name, present=True) as peer:
            await peer.message(topic, payload, 1)
            await peer.ping()
            await peer.quiet()
    return {"cross_authority_resume": "refused", "cross_authority_clean_reset": "refused",
            "new_listener_id": "accepted", "retained_inherited_state": "restored"}


async def invalid(exe, path):
    probes = {
        "mixed_token_password": ("", 'authorization {token:"one",user:"two",pass:"secret"}', ""),
        "incomplete_user": ("", "", 'authorization {user:"name"}'),
        "ambiguous_auth_block": ("", 'authorization{timeout:1}, authentication{timeout:1}', ""),
        "conflicting_guest_and_token": (GLOBAL_USERS, "", 'no_auth_user:"guest",authorization{token:"one"}'),
        "guest_scope_mismatch": (GLOBAL_USERS, 'no_auth_user:"tcp"', ""),
        "cannot_discard_inherited_user_acl": (
            'authorization {user:"name",pass:"value",permissions{publish:["allowed.>"]}}',
            'authorization {token:"fixture-local-only"}', ""),
        "empty_scope": ('authorization {users:[{user:"name",pass:"value",clients:[]}]}', "", ""),
        "unsupported_scope": ('authorization {users:[{user:"name",pass:"value",clients:["unknown"]}]}', "", ""),
    }
    for name, settings in probes.items():
        (path / "invalid.conf").write_text(make_config(19989, 19990, 19991, *settings))
        p = await asyncio.create_subprocess_exec(exe, "-t", "-c", "invalid.conf", cwd=path,
                                                 stdout=asyncio.subprocess.DEVNULL,
                                                 stderr=asyncio.subprocess.DEVNULL)
        assert await asyncio.wait_for(p.wait(), 3) == 1, name
    return {k: "refused" for k in probes}


async def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust", required=True, type=Path)
    p.add_argument("--expect-rust")
    p.add_argument("--json", required=True, type=Path)
    args = p.parse_args()
    binary = args.rust.resolve(strict=True)
    sha = hashlib.sha256(binary.read_bytes()).hexdigest()
    if args.expect_rust:
        assert sha == args.expect_rust
    with tempfile.TemporaryDirectory(prefix="nats-listener-policy-") as tmp:
        path = Path(tmp)
        async with asyncio.timeout(18):
            runtime = await scope_boundary(binary, path)
            rejected = await invalid(binary, path)
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == sha
    report = {"rust_sha256": sha, "runtime": runtime, "config": rejected}
    args.json.write_text(json.dumps(report, indent=2) + "\n")
    print(report)


if __name__ == "__main__":
    asyncio.run(main())
