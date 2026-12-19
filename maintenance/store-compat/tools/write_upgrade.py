#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Test native Rust upgrade and no-clobber refusals with brand new Linux test stores."""
from __future__ import annotations

import argparse
from pathlib import Path
import platform

from write_go import ONE, TWO, THREE, config, identify, oracle_binary, read_wire
from read_stream import manifest, save, sha
from handoff import command, refuse
from js_cases import acked, commit, create, delivery, durable, fetch, put
from wire import check, run, same


def unchanged(args, folder, store, flags, legacy=False):
    initial = manifest(store)
    save(folder / "before.json", initial)
    command([args.server, *flags, "-t"], folder, "syntax")
    refuse(args, folder, "recreate", store, b"create requires a new store directory", *flags)
    if not legacy:
        refuse(args, folder, "ordinary", store, b"refusing incompatible JetStream data")
    after = manifest(store)
    save(folder / "after.json", after)
    same(initial, after, "refusal changed files, metadata or layout")


def upgrade(args):
    folder = args.out / "native"
    folder.mkdir(mode=0o700)
    store, flags = config(folder)
    ordinary = ["-js", "-sd", str(store)]
    log = []
    with run(args.previous, directory=folder, args=ordinary) as old:
        log.append(identify(old, args.previous, ordinary))
        c = old(no_responders=True)
        create(c, storage="file")
        put(c, 1, ONE[1])
        put(c, 2, TWO[1], TWO[0])
        durable(c)
        first = fetch(c)
        delivery(first, body=ONE[1], pending=1)
        commit(c, first)
        acked(c, 1, 1)
        before = read_wire(c, [ONE, TWO], True)
    same(old.process.returncode, 0)
    native = store / "jetstream-rust/$G/rust-jetstream-v1/state.json"
    check(native.is_file(), "missing native image")
    unchanged(args, folder, store, flags, legacy=True)
    with run(args.server, directory=folder, args=ordinary) as new:
        log.append(identify(new, args.server, ordinary))
        c = new(no_responders=True)
        same(read_wire(c, [ONE, TWO], True), before)
        acked(c, 1, 1)
        second = fetch(c)
        delivery(second, body=TWO[1], subject=TWO[0], seq=2, delivered=2)
        commit(c, second)
        acked(c, 2)
        put(c, 3, THREE[1])
        added = read_wire(c, [ONE, TWO, THREE], True)
    same(new.process.returncode, 0)
    with run(args.server, directory=folder, args=ordinary) as cold:
        log.append(identify(cold, args.server, ordinary))
        c = cold(no_responders=True)
        same(read_wire(c, [ONE, TWO, THREE], True), added)
        acked(c, 2, 1)
    same(cold.process.returncode, 0)
    same([p.name for p in store.iterdir()], ["jetstream-rust"])
    save(folder / "upgrade.json", dict(journal=log, before=before, after=added,
                                       image_sha256=sha(native.read_bytes())))
    print("PASS native upgrade including durable ACK, append and cold restart", flush=True)


def refuse_existing(args):
    for case in ["raw-go", "raw-rust", "empty", "unknown", "orphan"]:
        folder = args.out / case
        folder.mkdir(mode=0o700)
        root, flags = config(folder)
        if case in ("raw-go", "raw-rust"):
            source = args.oracle if case == "raw-go" else args.server
            options = ["-js", "-sd", str(root)] if case == "raw-go" else flags
            with run(source, directory=folder, args=options) as live:
                c = live(no_responders=True)
                create(c, storage="file")
                put(c, 1, ONE[1])
                if case == "raw-rust":
                    before = manifest(root)
                    refuse(args, folder, "second", root, b"create requires a new store directory", *flags)
                    same(before, manifest(root))
                put(c, 2, TWO[1], TWO[0])
            same(live.process.returncode, 0)
        else:
            root.mkdir(mode=0o700)
            if case != "empty":
                path = root / ("jetstream" if case == "unknown" else "nats-write-pending-abc123")
                path.mkdir()
                (path / "unrecognized").write_bytes(b"foreign")
        unchanged(args, folder, root, flags, legacy=(case == "empty"))
        print("PASS create refused", case, "manifest unchanged", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("previous", "server", "oracle", "out"):
        parser.add_argument("--" + name, type=lambda s: Path(s).absolute(), required=True)
    args = parser.parse_args()
    same(platform.system(), "Linux")
    oracle_binary(args.oracle)
    identities = {key: sha(getattr(args, key).read_bytes()) for key in ("previous", "server", "oracle")}
    same(len(set(identities.values())), 3)
    args.out.mkdir(mode=0o700)
    save(args.out / "binaries.json", identities)
    upgrade(args)
    refuse_existing(args)


if __name__ == "__main__":
    main()
