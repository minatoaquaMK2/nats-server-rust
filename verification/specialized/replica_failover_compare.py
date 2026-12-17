#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Separate stock Go, current ordinary Rust, and historical Rust OpenRaft R3."""
from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile

import nats
from nats.js import api, errors

from go_consumer_info import STOCK_SHA, eventually
from test_full import Full, VOTERS, same, serving, wait

NAMES = ("A", "B", "C")
STREAM, SUBJECT = "CASE", "events.a"
BODY = {1: b"before\x00\xff", 2: b"after\xff\x00"}
NORMAL_GAP = "routes require headers and do not yet support clustered JetStream"
LAB_ENV = "NATS_RUST_EXPERIMENTAL_RAFT_CONFIG"


def digest(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


class Standard:
    """The ordinary route configuration, as in parity/topology_cases.py."""
    def __init__(self, binary, directory):
        self.binary, self.root = binary, directory
        self.reserved = [socket.socket() for _ in range(6)]
        for sock in self.reserved:
            sock.bind(("127.0.0.1", 0))
        addresses = [sock.getsockname()[1] for sock in self.reserved]
        self.clients = dict(zip(NAMES, addresses[:3], strict=True))
        self.routes = dict(zip(NAMES, addresses[3:], strict=True))
        self.processes = {}
        self.stderr = {}
        self.env = {k: v for k, v in os.environ.items() if k != LAB_ENV}

    def start(self, name):
        i = NAMES.index(name)
        self.reserved[i].close()
        self.reserved[i + 3].close()
        route = ", ".join(f'"nats-route://127.0.0.1:{port}"'
                          for peer, port in self.routes.items() if peer != name)
        cfg = self.root / f"{name}.conf"
        cfg.write_text(f'''server_name: {name}
jetstream {{ store_dir: "store-{name}" }}
cluster {{
 name: triple
 listen: "127.0.0.1:{self.routes[name]}"
 routes: [{route}]
 pool_size: -1
 compression: off
}}
''')
        log_path = self.root / f"{name}.log"
        with log_path.open("xb") as log:
            cmd = [self.binary, "-a", "127.0.0.1", "-p", str(self.clients[name]), "-c", cfg]
            self.processes[name] = subprocess.Popen(cmd, cwd=self.root, env=self.env,
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        self.stderr[name] = log_path

    def logs(self):
        return {k: v.read_text(errors="replace")[-2500:].replace(str(self.root), "<fixture>")
                for k, v in self.stderr.items()}

    async def link(self, name):
        async def ignore(_):
            pass
        return await nats.connect(f"nats://127.0.0.1:{self.clients[name]}",
            allow_reconnect=False, max_reconnect_attempts=0, connect_timeout=.4, error_cb=ignore)

    def close(self):
        for job in self.processes.values():
            cleanup(job)
        for item in self.reserved:
            item.close()


def terminate(job):
    """The measured event is graceful SIGTERM, never a SIGKILL fallback."""
    same(job.poll(), None, "controlled leader is live")
    job.terminate()
    same(job.wait(timeout=8), 0, "CLI completed graceful shutdown")


def cleanup(job):
    if job.poll() is None:
        job.terminate()
        try:
            job.wait(timeout=4)
        except subprocess.TimeoutExpired:
            job.kill()
            job.wait(timeout=4)


def config_shape(config):
    return {"name": config.name, "subjects": config.subjects,
            "storage": api.StorageType(config.storage).value, "replicas": config.num_replicas}


async def create(client):
    want = {"name": STREAM, "subjects": ["events.*"], "storage": "file", "replicas": 3}
    result = await client.add_stream(name=STREAM, subjects=want["subjects"],
        storage=api.StorageType.FILE, num_replicas=3)
    shape = config_shape(result.config)
    same(shape, want, "ordinary nats-py file stream configuration")
    return shape


def headers(seq):
    return {"Nats-Msg-Id": f"graceful-r3-{seq}", "Fixture-Mark": f"event-{seq}"}


async def put(client, seq):
    ack = await client.publish(SUBJECT, BODY[seq], headers=headers(seq))
    check = [ack.stream, ack.seq, bool(ack.duplicate)]
    same(check, [STREAM, seq, False], f"one PubAck at global sequence {seq}")
    return check


async def read(client, seq):
    message = await client.get_msg(STREAM, seq=seq)
    observed = [message.subject, message.seq, message.data.hex(), message.headers]
    same(observed, [SUBJECT, seq, BODY[seq].hex(), headers(seq)],
         f"exact committed bytes and headers at sequence {seq}")
    return observed


async def after(client):
    previous = await read(client, 1)
    ack = await put(client, 2)
    following = await read(client, 2)
    info = await client.stream_info(STREAM)
    state = [info.state.messages, info.state.first_seq, info.state.last_seq]
    same(state, [2, 1, 2], "stream state after leader changes")
    return {"prior_read": previous, "after_ack": ack, "after_read": following,
            "messages_first_last": state, "after_config": config_shape(info.config)}


async def go_run(binary, directory):
    fixture = Standard(binary, directory)
    try:
        for name in NAMES:
            fixture.start(name)
        async with contextlib.AsyncExitStack() as stack:
            peers = {}
            for name in NAMES:
                nc = await eventually(lambda: fixture.link(name), label=f"Go node {name} accepts NATS clients")
                same(nc.connected_url.port, fixture.clients[name], "Go client pinned to requested node")
                stack.push_async_callback(nc.close)
                peers[name] = nc.jetstream(timeout=2.5)
            # The stock control may briefly return retryable 503 while the
            # metadata group starts. Repeat only the identical named CREATE,
            # never publish, and fail immediately for an unrelated API error.
            async def form():
                try:
                    return await create(peers["A"])
                except (errors.ServiceUnavailableError, errors.NoStreamResponseError):
                    return None
            shape = await eventually(form, bool, label="Go metadata group places file stream")
            async def stream_on_a():
                return await peers["A"].stream_info(STREAM)
            before = await eventually(stream_on_a, lambda v: v.cluster and v.cluster.leader in NAMES,
                                      label="Go public stream leader")
            original = before.cluster.leader
            before_ack = await put(peers[original], 1)
            followers = sorted(set(NAMES) - {original})
            def caught_up(v):
                if not (v.cluster and v.cluster.leader == original and v.cluster.replicas):
                    return False
                return v.state.messages == 1 and sorted(
                    replica.name for replica in v.cluster.replicas if replica.current
                ) == followers
            await eventually(lambda: peers[original].stream_info(STREAM), caught_up,
                             label="Go reports two current public stream replicas")
            await asyncio.to_thread(terminate, fixture.processes[original])
            elected = await eventually(lambda: peers[followers[0]].stream_info(STREAM),
                                       lambda v: v.cluster and v.cluster.leader in followers,
                                       secs=20, label="Go replaces actual stream leader")
            successor = elected.cluster.leader
            return {"client_flow": {"created": shape, "before_ack": before_ack, **await after(peers[successor])},
                    "topology": {"source": "public stream INFO", "old_leader": original,
                                 "new_leader": successor, "two_followers_current": followers,
                                 "graceful_exit": 0}}
    except Exception as exc:
        raise RuntimeError(f"Go ordinary control: {exc!r}; logs={fixture.logs()}") from exc
    finally:
        fixture.close()


def default_gap(binary, directory):
    fixture = Standard(binary, directory)
    try:
        for name in NAMES:
            fixture.start(name)
        exits = {}
        for name, job in fixture.processes.items():
            try:
                exits[name] = job.wait(timeout=3)
            except subprocess.TimeoutExpired as exc:
                raise RuntimeError("ordinary Rust didn't reject cluster startup; re-evaluate the fixed gap "
                                   "with the unchanged replicas.failover case before updating this test") from exc
            same(exits[name], 1, f"ordinary Rust {name} rejects combined route/JetStream boot")
            if NORMAL_GAP not in fixture.stderr[name].read_text(errors="replace"):
                raise AssertionError(f"{name} exited for a different reason: {fixture.logs()}")
        return {"status": "known_gap_observed", "nodes": exits, "reason": NORMAL_GAP}
    finally:
        fixture.close()


async def opt_in_run(binary, keygen, directory):
    fixture = Full(directory, binary, keygen)
    try:
        for node in VOTERS:
            fixture.start(node)
        term, original = await asyncio.to_thread(fixture.leader)
        followers = sorted(set(VOTERS) - {original})
        async with fixture.link(original) as nc:
            same(nc.connected_url.port, fixture.nats[original], "opt-in client pinned to measured leader")
            await serving(nc)
            js = nc.jetstream(timeout=3)
            shape = await create(js)
            before_ack = await put(js, 1)
            def committed_copies():
                for node in VOTERS:
                    stream = fixture.engine(node)["streams"][STREAM]
                    record = stream["messages"]["1"]
                    if not (stream["seq"] == 1 and record["subject"] == SUBJECT
                            and base64.b64decode(record["data"], validate=True) == BODY[1]):
                        return False
                return True
            await asyncio.to_thread(wait, committed_copies, "all three opt-in applied checkpoints hold exact bytes")
            detail = await js.stream_info(STREAM)
            public_leader_before = detail.cluster.leader if detail.cluster else None
            same(detail.state.messages, 1, "one message visible through public INFO")
            await asyncio.to_thread(terminate, fixture.jobs[original])
        new_term, successor = await asyncio.to_thread(fixture.leader, followers, term)
        async with fixture.link(successor) as nc:
            same(nc.connected_url.port, fixture.nats[successor], "opt-in client pinned to elected successor")
            await serving(nc)
            js = nc.jetstream(timeout=3)
            result = await after(js)
            detail = await js.stream_info(STREAM)
            return {"client_flow": {"created": shape, "before_ack": before_ack, **result},
                    "topology": {"source": "persisted OpenRaft committed votes and Engine copies",
                                 "old_leader": f"NODE{original}", "new_leader": f"NODE{successor}",
                                 "terms": [term, new_term],
                                 "two_followers_applied": [f"NODE{node}" for node in followers],
                                 "public_leader_before": public_leader_before,
                                 "public_leader_after": detail.cluster.leader if detail.cluster else None,
                                 "public_replicas_after": [peer.name for peer in (detail.cluster.replicas or [])]
                                                          if detail.cluster else [],
                                 "graceful_exit": 0}}
    except Exception as exc:
        raise RuntimeError(f"opt-in Rust: {exc!r}; logs={fixture.logs()}") from exc
    finally:
        for job in fixture.jobs.values():
            cleanup(job)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("go", "rust", "openraft", "keygen", "report"):
        parser.add_argument(f"--{key}", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=1, choices=range(1, 11))
    args = parser.parse_args()
    if args.report.exists():
        parser.error("--report must be a new file")
    paths = {key: getattr(args, key).resolve(strict=True) for key in ("go", "rust", "openraft", "keygen")}
    binary_hashes = {key: digest(path) for key, path in paths.items()}
    same(binary_hashes["go"], STOCK_SHA, "official frozen Go v2.15.4")
    same(importlib.metadata.version("nats-py"), "2.17.0", "released nats-py")
    sessions = []
    failure = None
    for round_ in range(1, args.repeat + 1):
        row = {"round": round_}
        sessions.append(row)
        try:
            for key in ("go", "rust", "openraft"):
                with tempfile.TemporaryDirectory(prefix=f"replica-{key}-") as directory:
                    root = Path(directory)
                    if key == "go":
                        row[key] = await go_run(paths[key], root)
                    elif key == "rust":
                        row[key] = await asyncio.to_thread(default_gap, paths[key], root)
                    else:
                        row[key] = await opt_in_run(paths[key], paths["keygen"], root)
            same(row["openraft"]["client_flow"], row["go"]["client_flow"], "normalized ordinary client semantics")
            row["scoped_client_match"] = True
            print(f"round {round_}: stock Go passed; ordinary Rust gap reproduced; "
                  "opt-in Rust matched scoped client flow", flush=True)
        except Exception as exc:
            failure = str(exc)
            row["failure"] = failure
            print(f"round {round_} failed: {failure}", flush=True)
            break
    same({key: digest(path) for key, path in paths.items()}, binary_hashes, "input binaries unchanged")
    with args.report.open("x") as out:
        json.dump({"status": "failed" if failure else "passed", "nats_py": "2.17.0",
                   "binary_sha256": binary_hashes, "rounds": sessions,
                   "claim": "scoped client-flow comparison, not normal configuration or mixed compatibility"},
                  out, indent=2, sort_keys=True)
        out.write("\n")
    return 1 if failure else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
