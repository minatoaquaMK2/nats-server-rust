"""Run unmodified official nats-py API against one local candidate server."""
import argparse
import asyncio
import contextlib
import pathlib
import socket
import subprocess
import tempfile

import nats
from nats.errors import NoRespondersError, TimeoutError

def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]

@contextlib.asynccontextmanager
async def server(binary, *options, listen=None):
    p = listen or port()
    with tempfile.TemporaryFile() as logs:
        proc = subprocess.Popen([binary, "-a", "127.0.0.1", "-p", str(p), *options], stdout=logs, stderr=subprocess.STDOUT)
        try:
            for _ in range(150):
                if proc.poll() is not None:
                    logs.seek(0)
                    raise RuntimeError(logs.read().decode(errors="replace"))
                try:
                    rd, wr = await asyncio.open_connection("127.0.0.1", p)
                    async with asyncio.timeout(0.7):
                        assert (await rd.readline()).startswith(b"INFO ")
                    wr.close()
                    await wr.wait_closed()
                    break
                except (ConnectionRefusedError, asyncio.TimeoutError):
                    await asyncio.sleep(0.03)
            else:
                raise RuntimeError("Server did not produce INFO")
            yield f"nats://127.0.0.1:{p}"
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    await asyncio.to_thread(proc.wait, 2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    await asyncio.to_thread(proc.wait)

async def subscription_barrier(client):
    # nats-py 2.17 queues SUB in _pending, but flush() can send a PING
    # directly ahead of that queue. Wait until a same-client message behind
    # all subscriptions has actually traversed the server. Application
    # publications still use a separate client and the original assertions.
    topic = client.new_inbox()
    ready = await client.subscribe(topic)
    try:
        await client.publish(topic, b"ready")
        marker = await ready.next_msg(timeout=1)
        if marker.subject != topic or marker.data != b"ready":
            raise AssertionError("unexpected subscription readiness marker")
    finally:
        await ready.unsubscribe()

async def wildcard_binary(pub, sub):
    a = await sub.subscribe("pycore.wild.*")
    await subscription_barrier(sub)
    await pub.publish("pycore.wild.one", b"line\r\n\0\xff")
    await pub.publish("pycore.wild.one.two", b"not matched")
    await pub.flush()
    msg = await a.next_msg(timeout=1)
    assert (msg.subject, msg.data) == ("pycore.wild.one", b"line\r\n\0\xff")
    try:
        await a.next_msg(timeout=0.2)
    except TimeoutError:
        pass
    else:
        raise AssertionError("'*' matched more than one token")
    await a.unsubscribe()

async def headers_request(pub, sub):
    async def echo(msg):
        await msg.respond(msg.data + b"/ok")
    a = await sub.subscribe("pycore.request", cb=echo)
    b = await sub.subscribe("pycore.header")
    await subscription_barrier(sub)
    answer = await pub.request("pycore.request", b"hello", timeout=2)
    assert answer.data == b"hello/ok"
    await pub.publish("pycore.header", b"body", headers={"X-Test": "yes"})
    await pub.flush()
    got = await b.next_msg(timeout=1)
    assert (got.data, got.headers.get("X-Test")) == (b"body", "yes")
    try:
        await pub.request("pycore.absent", b"none", timeout=2)
    except NoRespondersError:
        pass
    else:
        raise AssertionError("Request returned without a matching application responder")
    await a.unsubscribe()
    await b.unsubscribe()

async def queues(pub, sub, third):
    seen = []
    complete = asyncio.Event()
    async def worker(msg):
        seen.append(int(msg.data))
        if len(seen) >= 12:
            complete.set()
    workers = [await c.subscribe("pycore.queue", queue="workers", cb=worker) for c in (sub, third)]
    fanout = await sub.subscribe("pycore.queue")
    await subscription_barrier(sub)
    await subscription_barrier(third)
    for i in range(12):
        await pub.publish("pycore.queue", str(i).encode())
    await pub.flush()
    await asyncio.wait_for(complete.wait(), 2)
    assert [int((await fanout.next_msg(timeout=1)).data) for _ in range(12)] == list(range(12))
    await asyncio.sleep(0.15)
    assert sorted(seen) == list(range(12)), seen
    for s in (*workers, fanout):
        await s.unsubscribe()

async def run(binary):
    failures = []
    async with server(binary) as address:
        pub, sub, third = await asyncio.gather(*(nats.connect(address, connect_timeout=1, allow_reconnect=False) for _ in range(3)))
        try:
            for label, operation in (
                ("wildcard + binary payload", lambda: wildcard_binary(pub, sub)),
                ("inbox/request + headers + no responders", lambda: headers_request(pub, sub)),
                ("queue group + plain subscriber", lambda: queues(pub, sub, third)),
            ):
                try:
                    await operation()
                except Exception as exc:
                    failures.append(f"{label}: {type(exc).__name__}: {exc}")
                    print("FAIL", failures[-1], flush=True)
                else:
                    print("PASS", label, flush=True)
            if not failures:
                await asyncio.wait_for(pub.drain(), 2)
                print("PASS native client drain", flush=True)
        finally:
            await asyncio.gather(*(c.close() for c in (pub, sub, third) if not c.is_closed))
    return bool(failures)

if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("official client tests rely on Python assertions")
    p = argparse.ArgumentParser()
    p.add_argument("server")
    args = p.parse_args()
    raise SystemExit(asyncio.run(run(str(pathlib.Path(args.server).resolve()))))
