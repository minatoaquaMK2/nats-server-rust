#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run source-level probes in new temporary trees. Never edit the Cargo cache."""
from hashlib import sha256
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PIN = "949610b8add14d9509fcdfa52089da21144272d4"
URL = "https://github.com/databendlabs/openraft"
QUEUE = Path("core/linearizable_read/pending_read_queue.rs")
STRICT = "if key.min_quorum_acked_at >= quorum_acked_at {"


def source():
    home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    matches = list((home / "git/checkouts").glob("openraft-*/" + PIN[:7]))
    matches = [p for p in matches if (p / "openraft/src" / QUEUE).exists()]
    if len(matches) != 1:
        raise ValueError(f"expected one offline OpenRaft checkout at {PIN}")
    cache = matches[0].resolve()
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=cache).strip()
    if head != PIN:
        raise ValueError("dependency revision mismatch")
    for line in (HERE / "openraft.sha256").read_text().splitlines():
        want, name = line.split()
        if sha256((cache / "openraft/src" / name).read_bytes()).hexdigest() != want:
            raise ValueError(f"OpenRaft source drift: {name}")
    return cache


def copy_sources(scratch):
    src = scratch / "src"
    shutil.copytree(ROOT, src, ignore=shutil.ignore_patterns(
        ".git", "target", "local", "__pycache__", ".venv*", "node_modules", ".DS_Store"))
    dest = scratch / "pinned"
    dest.mkdir()
    archive = scratch / "pin.tar"
    subprocess.run(["git", "archive", "-o", str(archive), PIN], cwd=source(), check=True, timeout=30)
    subprocess.run(["tar", "xf", str(archive)], cwd=dest, check=True, timeout=30)
    # Route only the pinned Git packages to this byte-identical local archive.
    # Cargo path sources have no source URL in the lock. Remove only those
    # lines in the throwaway locks. No dependency resolution or version change.
    line = f'source = "git+{URL}?rev={PIN}#{PIN}"\n'
    for lock, count in [(src / "Cargo.lock", 4), (src / "experiments/openraft/Cargo.lock", 5)]:
        body = lock.read_text()
        if body.count(line) != count:
            raise ValueError(f"review dependency pin in {lock}")
        lock.write_text(body.replace(line, ""))
    return src, dest / "openraft"


def build(src, dep, out, target, probe):
    def local(package, folder):
        return ["--config", f'patch."{URL}".{package}.path=' + json.dumps(str(folder))]

    args = ["cargo", *local("openraft", dep)]
    if probe:
        args += local("log-mem", dep.parent / "examples/log-mem")
    args += ["build", "--offline", "--locked"]
    if probe:
        args += ["--manifest-path", "experiments/openraft/Cargo.toml",
                 "-p", "nats-openraft-apply", "--bin", "read-authority"]
    else:
        args += ["--release", "--bin", "nats-server"]
    env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL="0", CARGO_NET_OFFLINE="true")
    (out / "cargo.json").write_text(json.dumps(args, indent=2) + "\n")
    with (out / "build.log").open("xb") as log:
        subprocess.run(args, cwd=src, env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=600)
    return target / ("debug/read-authority" if probe else "release/nats-server")


def probe(out, labels):
    with tempfile.TemporaryDirectory(prefix="authority-queue-") as tmp:
        scratch = Path(tmp)
        src, dep = copy_sources(scratch)
        bindir = src / "experiments/openraft/src/bin"
        bindir.mkdir(exist_ok=True)
        (bindir / "read-authority.rs").write_text(
            "fn main() { openraft::authority_queue::run::<nats_openraft_apply::Kind>(); }\n")
        lib = dep / "src/lib.rs"
        lib.write_text(lib.read_text() + "\n#[doc(hidden)]\npub mod authority_queue;\n")
        shutil.copyfile(HERE / "queue.rs", dep / "src/authority_queue.rs")
        queue = dep / "src" / QUEUE
        original = queue.read_text()
        if original.count(STRICT) != 1:
            raise ValueError("queue source drift")
        for name in labels:
            work = out / name
            work.mkdir()
            body = original.replace(STRICT, STRICT.replace(">=", ">")) if name == "equal" else original
            queue.write_text(body)
            (work / "queue.sha256").write_text(sha256(body.encode()).hexdigest() + "\n")
            binary = build(src, dep, work, scratch / "target", True)
            with (work / "rows").open("xb") as log, (work / "logic.log").open("xb") as errors:
                status = subprocess.run([binary], stdout=log, stderr=errors, timeout=30)
            (work / "exit").write_text(str(status.returncode) + "\n")
            if name == "equal":
                if status.returncode != 101 or "late" not in (work / "logic.log").read_text():
                    raise ValueError("equality mistake missed by the native queue check")
            else:
                status.check_returncode()
            print(name, status.returncode, flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out", type=Path)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    os.umask(0o077)
    args.out.mkdir(parents=True)
    probe(args.out.resolve(), ["clean"] if args.quick else ["clean", "equal", "restored"])
