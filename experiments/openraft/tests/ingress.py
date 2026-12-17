# SPDX-License-Identifier: Apache-2.0
"""Run via the Rust driver: only the ordinary released client carries data."""
import asyncio
import json
import os
import sys
from importlib.metadata import version

import nats
from nats.js.errors import APIError


def check(ok, detail):
    if not ok:
        raise RuntimeError(detail)


async def scenario(nc, phase):
    js = nc.jetstream(timeout=4)
    first = b"before\x00\xff"
    headers = {"Nats-Msg-Id": "m1", "X-Trace": "one"}
    if phase == "before":
        stream = await js.add_stream(name="R", subjects=["events.*"], num_replicas=3, storage="file")
        check(stream.config.num_replicas == 3, "bad R3 config")
        ack = await js.publish("events.data", first, headers=headers)
        check(ack.stream == "R" and ack.seq == 1 and not ack.duplicate, "bad first ACK")
    msg = await js.get_msg("R", seq=1)
    check(msg.seq == 1 and msg.data == first and msg.headers == headers, "first message")
    if phase == "after":
        ack = await js.publish("events.data", first, headers=headers)
        check(ack.duplicate and ack.seq == 1, "duplicate ACK")
        ack = await js.publish("events.data", b"after", headers={"Nats-Msg-Id": "m2"})
        check(not ack.duplicate and ack.seq == 2, "second ACK")
        msg = await js.get_msg("R", seq=2)
        check(msg.seq == 2 and msg.data == b"after", "second message")
    info = await js.stream_info("R")
    count = 1 if phase == "before" else 2
    check(info.state.messages == info.state.last_seq == count, "stream state")
    print(f"nats-py {phase} verified: messages={count}, last={info.state.last_seq}")


async def step(expected):
    line = await asyncio.to_thread(sys.stdin.readline)
    check(line and json.loads(line) == expected, "invalid synchronization step")


async def main():
    check(version("nats-py") == "2.17.0", "expected released nats-py 2.17.0")
    port, phase = sys.argv[1:]
    check(phase in ("before", "after", "fixed"), "phase")
    nc = await nats.connect("nats://127.0.0.1:" + str(int(port)),
                            token=os.environ["NATS_TEST_TOKEN"], allow_reconnect=False)
    try:
        if phase != "fixed":
            await scenario(nc, phase)
            return

        connected = nc.connected_url

        def signal(stage):
            check(nc.is_connected and nc.connected_url == connected, "socket changed")
            check(nc.stats["reconnects"] == 0, "connection was reestablished")
            print("R3-PIPE:" + json.dumps({"phase": stage, "reconnects": 0}), flush=True)

        await scenario(nc, "before")
        signal("before")
        await step("after")
        await scenario(nc, "after")
        signal("after")
        await step("lost-majority")
        try:
            await nc.jetstream(timeout=4).stream_info("R")
        except APIError as e:
            check(e.code == 503, f"expected unavailable, got {e}")
        else:
            raise RuntimeError("stream answered without majority")
        signal("lost-majority")
    finally:
        await nc.close()


asyncio.run(asyncio.wait_for(main(), 40))
