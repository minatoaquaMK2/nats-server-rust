# SPDX-License-Identifier: Apache-2.0
"""Real-process storage ownership on Unix, fresh local directories only.

Pass the ordinary nats-server binary first, then the opt-in nats-r3-local.
An individual voter does not constitute a quorum. This checks ownership
and startup exclusion only, never a replicated write or a service claim.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Barrier
import time

from launch_routed_cli import check, event, greeting, routed_config


def refuse(command, root):
    p = subprocess.run(command, cwd=root, capture_output=True, timeout=5)
    check(p.returncode > 0, "expected normal storage refusal")
    return p.stderr.decode("utf-8", "replace")


def race(ordinary, host, first):
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            endpoint = "127.0.0.1:%s" % sock.getsockname()[1]
            commands, ports, _ = routed_config(root, host)
        name = "Pipit"  # no bootstrap leadership, no network peers
        store = root / (name + ".js")
        config = root / "ordinary.conf"
        config.write_text(f'listen: "{endpoint}"\nserver_name: LocalOnly\n'
                          f'jetstream {{ store_dir: {json.dumps(str(store))} }}\n')
        # The standard server must not accept the routed profile without an
        # injected backend, even when all fields otherwise parse.
        reason = refuse([ordinary, "-t", "-c", root / (name + ".conf")], root)
        check("do not yet support clustered JetStream" in reason, "default guard changed")
        args = {"standalone": [ordinary, "-c", config], "routed": commands[name]}
        addrs = {"standalone": endpoint, "routed": ports[name]}
        procs = {}
        ready = Barrier(2, timeout=3)

        def start(role):
            if first is None:
                ready.wait()
            procs[role] = subprocess.Popen(args[role], cwd=root, stdin=subprocess.DEVNULL,
                                           stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)

        def serving(role):
            info = asyncio.run(greeting(addrs[role], procs[role]))
            check(info["server_name"] == (name if role == "routed" else "LocalOnly"),
                  "unexpected worker won port")

        try:
            if first is None:
                with ThreadPoolExecutor(max_workers=2) as workers:
                    list(workers.map(start, args))
            else:
                start(first)
                serving(first)
                start(next(k for k in args if k != first))
            end = time.monotonic() + 5
            while time.monotonic() < end and all(p.poll() is None for p in procs.values()):
                time.sleep(0.02)
            winners = [k for k, p in procs.items() if p.poll() is None]
            check(len(winners) == 1, "mixed storage must have exactly one owner")
            winner = winners[0]
            check(first is None or winner == first, "first owner was replaced")
            loser = next(k for k in args if k != winner)
            rejected = procs[loser]
            check(rejected.returncode > 0, "expected startup refusal, not process crash")
            cause = rejected.stderr.read().decode("utf-8", "replace")
            check(any(s in cause for s in ("WouldBlock", "Resource temporarily unavailable",
                  "refusing standalone JetStream", "refusing replicated JetStream",
                  "fresh directory must be empty", "refusing incompatible JetStream data")),
                  "other startup failure")
            serving(winner)
            procs[winner].terminate()
            procs[winner].wait(timeout=5)
            # No live lock: the persisted marker alone must still reject reuse.
            expected = "refusing " + winner + " JetStream" if winner == "standalone" else "refusing replicated JetStream"
            check(expected in refuse(args[loser], root), "foreign marker not recognized offline")
            check((store / "jetstream-rust").exists() == (winner == "standalone"),
                  "unexpected standalone engine")
            check((store / "raft.full").exists() == (winner == "routed"), "unexpected voter image")
            event("storage_exclusion", first=first or "simultaneous", winner=winner,
                  loser=loser, offline_refused=True, standard_guard=True)
        finally:
            for p in procs.values():
                if p.poll() is None:
                    p.terminate()
                    p.wait(timeout=5)
                p.stderr.close()


if __name__ == "__main__":
    normal, experimental = (Path(s).resolve(strict=True) for s in sys.argv[1:])
    for schedule in ["standalone", "routed", None, None, None]:
        race(normal, experimental, schedule)
