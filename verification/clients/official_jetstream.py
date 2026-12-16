"""Single-node JetStream persistence and consumer integration using official nats-py."""
import argparse
import asyncio
import pathlib
import tempfile

import nats
from nats.js.api import AckPolicy, ConsumerConfig, StorageType, StreamConfig

from official_client import port, server

async def test(binary):
    listen = port()
    with tempfile.TemporaryDirectory(prefix="nats-js-acceptance-") as directory:
        async with server(binary, "-js", "-sd", directory, listen=listen) as address:
            nc = await nats.connect(address, connect_timeout=1, allow_reconnect=False)
            try:
                js = nc.jetstream(timeout=2)
                await js.add_stream(config=StreamConfig(name="ORDERS", subjects=["orders.>"], storage=StorageType.FILE))
                a, b = [await js.publish("orders.new", payload, timeout=2) for payload in (b"one", b"two")]
                assert (a.stream, a.seq, b.seq) == ("ORDERS", 1, 2)
                await js.add_consumer("ORDERS", config=ConsumerConfig(durable_name="WORKER", ack_policy=AckPolicy.EXPLICIT, filter_subject="orders.>"))
                pull = await js.pull_subscribe("orders.>", durable="WORKER", stream="ORDERS")
                [first] = await pull.fetch(batch=1, timeout=2)
                assert first.data == b"one"
                await first.ack_sync(timeout=2)
                print("PASS file stream, publish acknowledgment and durable pull/ack", flush=True)
            finally:
                await nc.close()

        async with server(binary, "-js", "-sd", directory, listen=listen) as address:
            nc = await nats.connect(address, connect_timeout=1, allow_reconnect=False)
            try:
                js = nc.jetstream(timeout=2)
                info = await js.stream_info("ORDERS")
                assert (info.state.messages, info.state.last_seq) == (2, 2)
                pull = await js.pull_subscribe("orders.>", durable="WORKER", stream="ORDERS")
                [second] = await pull.fetch(batch=1, timeout=2)
                assert second.data == b"two"
                await second.ack_sync(timeout=2)
                c = await js.publish("orders.new", b"three", timeout=2)
                assert c.seq == 3
                print("PASS same-implementation restart: stream, sequence and durable ack state", flush=True)
            finally:
                await nc.close()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("server")
    asyncio.run(test(str(pathlib.Path(p.parse_args().server).resolve())))
