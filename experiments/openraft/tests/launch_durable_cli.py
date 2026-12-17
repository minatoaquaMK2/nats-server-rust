# SPDX-License-Identifier: Apache-2.0
"""Bounded opt-in host: three processes plus trusted pre-network replay proof.

Run with the absolute path to nats-r3-local. Never uses existing settings.
"""
import asyncio
import base64
import hashlib
from contextlib import ExitStack
from importlib.metadata import version
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile

import nats
from nats.js.errors import APIError


def check(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def event(phase, **fields):
    print(json.dumps(dict(phase=phase, **fields), sort_keys=True), flush=True)


def config(root, binary):
    names = ["Mallard", "Pipit", "Wren"]
    with ExitStack() as stack:
        def endpoint():
            s = stack.enter_context(socket.socket())
            s.bind(("127.0.0.1", 0))
            return "127.0.0.1:%s" % s.getsockname()[1]

        ports = {n: endpoint() for n in names}
        rpc = {n: endpoint() for n in names}
        pins = []
        token = secrets.token_hex(24)
        commands = {}
        for name in names:
            keyfile = root / (name + ".seed")
            key = subprocess.check_output(
                [binary, "--new-local-key", keyfile], text=True, timeout=4
            ).strip()
            pins.append(dict(name=name, listen=rpc[name], key=key))
            others = ["nats://" + rpc[other] for other in names if other != name]
            path = root / (name + ".conf")
            store = root / (name + ".js")
            store.mkdir(mode=0o700)
            path.write_text(
                f'listen: "{ports[name]}"\nserver_name: "{name}"\n'
                f'authorization {{ token: "{token}" }}\njetstream {{ store_dir: {json.dumps(str(store))} }}\n'
                f'cluster {{\n name: "LocalR3"\n listen: "{rpc[name]}"\n'
                f' routes: {json.dumps(others)}\n}}\n'
            )
            path.chmod(0o600)
            commands[name] = [
                binary, "--provision-r3", "-c", path,
                "--pins", root / "pins.json", "--server-key", keyfile,
            ]
        (root / "pins.json").write_text(
            json.dumps(dict(cluster="LocalR3", stream="R", members=pins[::-1]))
        )
    return commands, ports, token


def view(info, alive, names):
    c = info.cluster
    check(c and c.name == "LocalR3" and c.leader in alive, "missing leader")
    actual = {r.name: r.current for r in c.replicas}
    expected = {n: n in alive for n in names if n != c.leader}
    check(len(c.replicas) == 2 and actual == expected, ("followers", actual, expected))
    return dict(leader=c.leader, followers=actual, messages=info.state.messages)


async def ready(operation, deadline=14):
    stop = asyncio.get_running_loop().time() + deadline
    while True:
        try:
            return await operation()
        except APIError as exc:
            if exc.code != 503 or asyncio.get_running_loop().time() >= stop:
                raise
            await asyncio.sleep(0.15)


async def probe(procs, ports, token, clients, root, commands):
    for name, proc in procs.items():
        for _ in range(150):
            check(proc.poll() is None, f"{name} exited before serving")
            try:
                _, writer = await asyncio.open_connection(*ports[name].split(":"))
                writer.close()
                await writer.wait_closed()
                break
            except OSError:
                await asyncio.sleep(0.04)
        else:
            raise RuntimeError("listener not up")
        clients[name] = await nats.connect(
            "nats://" + ports[name], token=token, allow_reconnect=False,
            dont_randomize=True,
        )
        check(clients[name].connected_url.port == int(ports[name].split(":")[1]),
              "unexpected listener")
    event("launched", pids={n: p.pid for n, p in procs.items()}, ports=ports,
          client=version("nats-py"))
    api = {n: c.jetstream(timeout=5) for n, c in clients.items()}
    names = set(procs)
    first = await ready(lambda: api["Wren"].add_stream(
        name="R", subjects=["events.*"], storage="file", num_replicas=3
    ))
    check(first.config.num_replicas == 3, "not R3")
    event("created", **view(first, names, names))
    leader = first.cluster.leader
    followers = sorted(names - {leader})
    headers = {"Nats-Msg-Id": "m1", "X-Trace": "alpha"}
    payload = b"before\x00\xff"
    ack = await api[followers[0]].publish("events.data", payload, headers=headers)
    check(ack.seq == 1 and ack.stream == "R" and not ack.duplicate, "first ACK")
    for name in sorted(names):
        info = await api[name].stream_info("R")
        check(info.state.messages == info.state.last_seq == 1, "unexpected state")
        check(info.cluster.leader == leader, "inconsistent leader")
        event("before", via=name, **view(info, names, names))
    # No driver-selected successor, no hidden election/transport controls.
    await clients[leader].close()
    procs[leader].kill()
    procs[leader].wait(timeout=5)
    event("killed", name=leader, pid=procs[leader].pid)
    survivors = names - {leader}
    new = None
    for name in followers:
        info = await ready(lambda: api[name].stream_info("R"))
        event("after", via=name, **view(info, survivors, names))
        check(info.state.messages == info.state.last_seq == 1, "lost state")
        check(new is None or new == info.cluster.leader, "inconsistent new leader")
        new = info.cluster.leader
    last = (survivors - {new}).pop()
    js = api[last]
    msg = await js.get_msg("R", seq=1)
    check(msg.data == payload and msg.headers == headers, "old payload")
    ack = await js.publish("events.data", payload, headers=headers)
    check(ack.duplicate and ack.seq == 1, "dedup after election")
    ack2 = await js.publish("events.data", b"after", headers={"Nats-Msg-Id": "m2"})
    check(ack2.seq == 2 and not ack2.duplicate, "new ACK")
    check((await api[new].get_msg("R", seq=2)).data == b"after", "new payload")
    info = await js.stream_info("R")
    check(info.state.messages == info.state.last_seq == 2, "bad final state")
    event("continued", via=last, old_seq=ack.seq, duplicate=ack.duplicate,
          new_seq=ack2.seq, **view(info, survivors, names))
    # Former leader ran no peers after its kill; seq2 was written while down.
    cmd = list(commands[leader])
    cmd[1] = '--resume-r3'
    store = root / (leader + '.js')
    saved = root / (leader + '.saved')
    store.rename(saved)
    store.mkdir(mode=0o700)
    try:
        for attempt in [cmd, commands[leader]]:
            result = subprocess.run(attempt, cwd=root, capture_output=True, timeout=5)
            check(result.returncode > 0 and not result.stdout, 'empty directory or reused seed accepted')
        event('empty_rejected', voter=leader)
    finally:
        store.rmdir()
        saved.rename(store)
    prior_pid = procs[leader].pid
    proc = procs[leader] = subprocess.Popen(cmd, cwd=root, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True)
    proof = json.loads(await asyncio.wait_for(asyncio.to_thread(proc.stdout.readline),5))
    check(proof['phase']=='pre_network_replay' and proof['pid']==proc.pid!=prior_pid,'no fresh PID proof')
    check(proof['committed'] is not None and proof['applied']==proof['committed'] and proof['voters']==[1,2,3], 'bad local prefix')
    sample = proof['sample']
    check(proof['last_seq']==sample['seq']==1, 'resume did not see exactly the old prefix')
    check(sample['body_b64_sha256']==hashlib.sha256(base64.b64encode(payload)).hexdigest() and sample['id_sha256']==hashlib.sha256(b'm1').hexdigest(),'wrong local payload or dedup')
    print(json.dumps(proof, sort_keys=True), flush=True)
    for _ in range(80):
        check(proc.poll() is None,'resumed voter exited')
        info = await ready(lambda: js.stream_info('R'))
        if info.cluster.leader == new and len(info.cluster.replicas)==2 and all(r.current for r in info.cluster.replicas):
            break
        await asyncio.sleep(.1)
    else:
        raise RuntimeError('original voter failed to rejoin')
    check(info.state.last_seq==2, 'missing suffix')
    event('rejoined', **view(info,names,names))
    ack3 = await js.publish('events.data',b'third', headers={'Nats-Msg-Id':'m3'})
    check(ack3.seq==3 and not ack3.duplicate,'no post-rejoin ACK')
    clients[leader] = await nats.connect('nats://'+ports[leader], token=token,allow_reconnect=False)
    resumed = clients[leader].jetstream(timeout=5)
    info = await resumed.stream_info('R')
    check(info.state.last_seq==3 and (await resumed.get_msg('R',seq=2)).data==b'after' and (await resumed.get_msg('R',seq=3)).data==b'third','post-rejoin contents')
    event('post_rejoin', via=leader, new_seq=ack3.seq, **view(info,names,names))
    await clients[leader].close()
    proc.kill()
    proc.wait(timeout=5)
    proc.stdout.close()
    await clients[new].close()
    procs[new].kill()
    procs[new].wait(timeout=5)
    event("killed", name=new, pid=procs[new].pid)
    try:
        await js.stream_info("R")
    except APIError as err:
        check(err.code == 503, "expected no majority response")
        check(clients[last].is_connected and clients[last].stats["reconnects"] == 0,
              "lost surviving connection")
        event("no_quorum", via=last, code=err.code, reconnects=clients[last].stats["reconnects"])
    else:
        raise RuntimeError("read without majority")


async def main(binary):
    check(version("nats-py") == "2.17.0", "expected released nats-py 2.17.0")
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        commands, ports, token = config(root, binary)
        procs, clients = {}, {}
        try:
            for name, cmd in reversed(commands.items()):
                procs[name] = subprocess.Popen(cmd, cwd=root, stdin=subprocess.DEVNULL)
            await probe(procs, ports, token, clients, root, commands)
        finally:
            for c in clients.values():
                await c.close()
            for p in procs.values():
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=5)


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(Path(sys.argv[1]).resolve(strict=True)), timeout=60))
