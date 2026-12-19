#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""An expired explicit ACK can redeliver a stream position only once per attempt."""
import time

from consumer_fixture import DURABLE, NAMES, STREAM, body, main, same


async def redelivery(lab):
    leader = await lab.setup(ack_wait=3)
    followers = [node for name, node in lab.nodes.items() if name != leader]
    first = await lab.connect(followers[0])
    second = await lab.connect(followers[1])
    reader = await lab.bind(first)
    other = await lab.bind(second)
    for seq in range(1, 5):
        await lab.ack(first, await lab.fetch(first, reader, seq))
    await lab.info(second, 4, 4, 0, 1)
    started = time.monotonic()
    last = await lab.fetch(first, reader, 5)
    view = await lab.info(second, 5, 4, 1, 0)
    same((view.config.ack_wait, view.num_redelivered), (3, 0))
    again, = await other.fetch(1, timeout=8)
    elapsed = time.monotonic() - started
    assert elapsed >= 3, f"reissued before AckWait: {elapsed}"
    meta = again.metadata
    same((again.subject, again.data, again.headers["X-Seq"]), ("events.a", body(5), "5"))
    same((meta.stream, meta.consumer, meta.num_delivered, meta.num_pending),
         (STREAM, DURABLE, 2, 0))
    same((meta.sequence.stream, meta.sequence.consumer), (5, 6))
    same(meta.timestamp, last.metadata.timestamp)
    view = await lab.info(first, 6, 4, 1, 0, stream_delivered=5)
    same(view.num_redelivered, 1)
    lab.event("redelivery", original=last.reply, repeated=again.reply, elapsed=elapsed,
              original_via=first.node.name, repeated_via=second.node.name)
    # The first delivery finishes while the second attempt is in flight.
    # No extra read, heartbeat, flush or shutdown between the confirmation
    # and SIGKILL can help the leader propagate the commit watermark.
    same(view.cluster.leader, leader)
    old = lab.nodes[leader]
    reply = await last.ack_sync(timeout=5)
    old.proc.kill()
    same(old.proc.wait(timeout=5), -9)
    same((reply.data, reply.headers, reply.reply), (b"", None, ""))
    lab.event("kill_after_ack", via=first.node.name, subject=last.reply, killed=leader)
    live = NAMES - {leader}
    current = await lab.info(second, 6, 6, 0, 0, live, stream_delivered=5, stream_floor=5)
    assert current.cluster.leader in live
    await lab.ack(second, again)
    await lab.info(first, 6, 6, 0, 0, live, stream_delivered=5, stream_floor=5)
    await lab.duplicate(first, last.reply)
    await lab.info(second, 6, 6, 0, 0, live, stream_delivered=5, stream_floor=5)
    await lab.stream(first, 5, live)
    await lab.put(first, 6)
    msg, = await other.fetch(1, timeout=5)
    same((msg.metadata.sequence.consumer, msg.metadata.sequence.stream), (7, 6))
    same((msg.subject, msg.data, msg.headers["X-Seq"]), ("events.a", body(6), "6"))
    await lab.ack(second, msg)
    await lab.info(first, 7, 7, 0, 0, live, stream_delivered=6, stream_floor=6)
    lab.event("after_redelivery", leader=current.cluster.leader, confirmed=msg.reply)


if __name__ == "__main__":
    main(redelivery)
