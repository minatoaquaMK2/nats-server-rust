# SPDX-License-Identifier: Apache-2.0
"""Official nats-py JetStream services against one disposable loopback server.

Run the same suite separately against Go and Rust. All probes use fresh temporary
stores, never a user store. No package installation or downloads at runtime.
"""
import argparse
import asyncio
import importlib.metadata
import socket
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path

import nats
from nats.js.api import AckPolicy, ConsumerConfig, StorageType
from nats.js.errors import KeyNotFoundError, KeyWrongLastSequenceError


@asynccontextmanager
async def service(binary, store, kill=False):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with tempfile.TemporaryFile() as log:
        process = await asyncio.create_subprocess_exec(
            binary, "-a", "127.0.0.1", "-p", str(port), "-js", "-sd", store,
            stdout=log, stderr=log,
        )
        client = None
        try:
            for _ in range(300):
                if process.returncode is not None:
                    log.seek(0)
                    raise RuntimeError(log.read().decode(errors="replace"))
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", port)
                    writer.close()
                    await writer.wait_closed()
                    break
                except OSError:
                    await asyncio.sleep(0.01)
            else:
                raise TimeoutError("server did not listen")
            client = await nats.connect(
                f"nats://127.0.0.1:{port}", connect_timeout=2, allow_reconnect=False
            )
            yield client.jetstream(timeout=3)
        finally:
            if process.returncode is None and kill:
                process.kill()
            if client:
                await client.close()
            if process.returncode is None and not kill:
                process.terminate()
            try:
                await asyncio.wait_for(process.wait(), 3)
            except TimeoutError:
                process.kill()
                await process.wait()


async def durable(binary, store, kill=False):
    async with service(binary, store, kill=kill) as js:
        await js.add_stream(name="T", subjects=["events.>"], storage=StorageType.FILE)
        for body in [b"one", b"\x00\xff\r\n"]:
            await js.publish("events.a", body)
        await js.add_consumer("T", config=ConsumerConfig(
            durable_name="C", ack_policy=AckPolicy.EXPLICIT, filter_subject="events.*"
        ))
        sub = await js.pull_subscribe("events.*", durable="C", stream="T")
        [one] = await sub.fetch(batch=1, timeout=2)
        assert one.data == b"one"
        await one.ack_sync(timeout=2)
    async with service(binary, store) as js:
        info = await js.consumer_info("T", "C")
        assert info.ack_floor.stream_seq == 1
        sub = await js.pull_subscribe("events.*", durable="C", stream="T")
        [two] = await sub.fetch(batch=1, timeout=2)
        assert two.data == b"\x00\xff\r\n"
        await two.ack_sync(timeout=2)
        assert (await js.publish("events.a", b"three")).seq == 3


async def kv(binary, store):
    async with service(binary, store) as js:
        for direct in [False, True]:
            kv = await js.create_key_value(bucket=f"KV{int(direct)}", history=3, direct=direct)
            one = await kv.create("room.a", b"one")
            two = await kv.update("room.a", b"two", last=one)
            assert two == one + 1
            assert (await kv.get("room.a", revision=one)).value == b"one"
            assert (await kv.get("room.a")).value == b"two"
            try:
                await kv.update("room.a", b"stale", last=one)
            except KeyWrongLastSequenceError:
                pass
            else:
                raise AssertionError("stale KV CAS accepted")
            await kv.delete("room.a")
            try:
                await kv.get("room.a")
            except KeyNotFoundError:
                pass
            else:
                raise AssertionError("deleted KV visible")
            await kv.create("room.a", b"new")
            await kv.purge("room.a")
            assert (await kv.status()).values == 1


async def watch(binary, store):
    async with service(binary, store) as js:
        kv = await js.create_key_value(bucket="LIVE", history=3, storage=StorageType.MEMORY)
        await kv.put("r.a", b"first")
        await kv.put("r.a", b"latest")
        await kv.put("r.b", b"second")
        watcher = await kv.watch("r.*")
        try:
            first = await watcher.updates(timeout=2)
            second = await watcher.updates(timeout=2)
            assert (first.value, second.value) == (b"latest", b"second")
            assert await watcher.updates(timeout=2) is None
            await kv.put("r.b", b"changed")
            assert (await watcher.updates(timeout=2)).value == b"changed"
        finally:
            await watcher.stop()
        assert sorted(await kv.keys()) == ["r.a", "r.b"]
        assert [entry.value for entry in await kv.history("r.a")] == [b"first", b"latest"]


async def objects(binary, store):
    async with service(binary, store) as js:
        bucket = await js.create_object_store(bucket="OBJ", storage=StorageType.MEMORY)
        payload = bytes(range(256)) * 10240
        info = await bucket.put("many.bin", payload)
        assert info.chunks > 1
        assert (await bucket.get("many.bin")).data == payload
        await bucket.put("tiny.bin", b"small")
        assert sorted(i.name for i in await bucket.list()) == ["many.bin", "tiny.bin"]
        await bucket.put("many.bin", b"replacement")
        assert (await bucket.get("many.bin")).data == b"replacement"
        await bucket.delete("tiny.bin")
        assert [i.name for i in await bucket.list(ignore_deletes=True)] == ["many.bin"]


async def main():
    tests = [durable, kv, watch, objects]
    p = argparse.ArgumentParser()
    p.add_argument("binary", type=Path)
    p.add_argument("--kill-after-ack", action="store_true",
                   help="independent native durability assertion (not an upstream guarantee)")
    p.add_argument("--only", choices=[test.__name__ for test in tests])
    args = p.parse_args()
    print("nats-py", importlib.metadata.version("nats-py"), flush=True)
    for test in tests:
        if not args.only or args.only == test.__name__:
            with tempfile.TemporaryDirectory(prefix="js-services-") as store:
                async with asyncio.timeout(30):
                    if test == durable and args.kill_after_ack:
                        await test(args.binary.resolve(), store, kill=True)
                    else:
                        await test(args.binary.resolve(), store)
                print("PASS", test.__name__, flush=True)


if __name__ == "__main__":
    asyncio.run(main())
