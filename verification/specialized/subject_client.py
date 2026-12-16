"""Ordinary synthetic loopback nats-py exercise; not part of the fixed panel."""
import argparse
import asyncio
import hashlib
import importlib.metadata
import json
from pathlib import Path
import socket
import subprocess
import tempfile
import nats

EXPECTED = {"one": ["lab.x"], "tail": ["lab.x", "lab.x.y"], "observer": ["lab", "lab.x", "lab.x.y", "elsewhere.x"]}

async def exercise(proc, url):
    for _ in range(90):
        if proc.poll() is not None:
            raise RuntimeError("broker failed to start")
        try:
            with socket.create_connection(("127.0.0.1", int(url.rsplit(":", 1)[-1])), .1):
                break
        except OSError:
            await asyncio.sleep(.05)
    else:
        raise TimeoutError("broker did not become ready")
    subscriber = await nats.connect(url, allow_reconnect=False)
    publisher = await nats.connect(url, allow_reconnect=False)
    events = {name: [] for name in EXPECTED}
    done = asyncio.Event()
    def callback(name):
        async def accept(msg):
            if msg.data != msg.subject.encode():
                done.set()
                return
            events[name].append(msg.subject)
            if name == "observer" and msg.subject == "elsewhere.x":
                done.set()
        return accept
    try:
        for name, subject in [("one", "lab.*"), ("tail", "lab.>"), ("observer", ">")]:
            await subscriber.subscribe(subject, cb=callback(name))
        await subscriber.flush(timeout=2)
        for subject in EXPECTED["observer"]:
            await publisher.publish(subject, subject.encode())
        await publisher.flush(timeout=2)
        await asyncio.wait_for(done.wait(), 2)
        await subscriber.drain()
        if events != EXPECTED:
            raise AssertionError((events, EXPECTED))
        return events
    finally:
        if not subscriber.is_closed:
            await subscriber.close()
        await publisher.close()

def trial(binary):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with tempfile.TemporaryFile() as out:
        p = subprocess.Popen([str(binary), "-a", "127.0.0.1", "-p", str(port)], stdout=out, stderr=out)
        try:
            return asyncio.run(exercise(p, f"nats://127.0.0.1:{port}"))
        finally:
            if p.poll() is None:
                p.terminate()
            try:
                p.wait(3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(3)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.repeat <= 10:
        parser.error("repetitions must be between 1 and 10")
    expected_go = "4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c"
    client = importlib.metadata.version("nats-py")
    if client != "2.17.0":
        parser.error("pin nats-py==2.17.0")
    with args.report.open("x") as report:
        results = {}
        for name, binary in (("go", args.go), ("rust", args.rust)):
            binary = binary.resolve(strict=True)
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            if name == "go" and digest != expected_go:
                raise ValueError("official pinned Go release digest mismatch")
            results[name] = {
                "binary_sha256": digest,
                "rounds": [trial(binary) for _ in range(args.repeat)],
            }
            if hashlib.sha256(binary.read_bytes()).hexdigest() != digest:
                raise ValueError("binary changed while running")
        json.dump({"client": client, "cases": results}, report, indent=2)
        report.write("\n")


if __name__ == "__main__":
    main()
