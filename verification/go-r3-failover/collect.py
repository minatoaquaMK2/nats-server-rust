#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Collect fresh same-connection leader-change traces. Score them with receipts.py."""
import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile

from lab import HERE, LEGACY, NoMonitor, SDKFailure, run_group
from compare import SDK, VERSION, PIN, check
from run import digest, write
from verify import GO_SOURCE, check_source, prepare


def build(oracle, rust, temp, logs, env):
    """Use the pinned module and an external build directory. Never edit either tree."""
    def go(label, *args):
        cmd = ["go", *map(str, args)]
        dest = logs / (label + ".log")
        with dest.open("xb") as log, (logs / (label + ".stderr")).open("xb") as err:
            result = subprocess.run(cmd, cwd=oracle, env=env, stdout=log, stderr=err, timeout=360)
        write(logs / (label + ".json"), dict(command=cmd, exit=result.returncode, proxy=env["GOPROXY"]))
        check(result.returncode == 0, f"go {label} failed, see {logs}")
        return dest.read_text()

    files = [LEGACY / "positions.go", HERE / "observations.go", HERE / "client.go", HERE / "observations_test.go"]
    for path in files:
        shutil.copyfile(path, temp / path.name)
    sources = [temp / p.name for p in files]
    go("leader-tests", "test", "-mod=readonly", "-count=1", "-v", *sources)
    go("leader-vet", "vet", "-mod=readonly", *sources)
    binaries = {"go": temp / "go-server", "client": temp / "client", "rust": rust}
    for name, args in (("go", ["."]), ("client", sources[:-1])):
        go(name + "-build", "build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-o", binaries[name], *args)
        meta = go(name + "-version", "version", "-m", binaries[name])
        check(meta.splitlines()[0].endswith(": go1.27.5"), "wrong Go toolchain")
        if name == "client":
            check(["dep", SDK, VERSION, PIN] in [line.split() for line in meta.splitlines()],
                  "unexpected SDK in the test binary")
    check_source(oracle)
    return binaries


def fingerprints(binaries):
    return {key: {"path": str(path), "sha256": digest(path)} for key, path in binaries.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path, help="pristine pinned Go server sources")
    parser.add_argument("output", type=Path, help="fresh evidence directory outside the sources")
    parser.add_argument("--rust", type=Path, required=True, help="ordinary default nats-server binary")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--download", action="store_true", help="permit Go proxy only for initial module preparation")
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("positive --rounds required")
    os.umask(0o077)
    oracle = args.oracle.resolve(strict=True)
    binary = args.rust.resolve(strict=True)
    out = args.output.resolve()
    for tree in (oracle, HERE.parents[1]):
        check(not out.is_relative_to(tree), f"keep observations outside {tree}")
    out.mkdir(parents=True)
    status = dict(state="PREPARING", target=args.rounds, oracle=GO_SOURCE, runs=[])

    def save(state, **fields):
        status.update(state=state, **fields)
        write(out / "status.json", status)

    save("PREPARING")
    try:
        if platform.system() != "Linux" or os.getuid() == 0 or not Path("/proc/self/net/tcp").is_file():
            raise NoMonitor("use unprivileged Linux with local procfs for both processes")
        logs = out / "preflight"
        logs.mkdir()
        check_source(oracle)
        env = prepare(oracle, logs, args.download)
        with tempfile.TemporaryDirectory(prefix="r3-sdk-") as builddir:
            binaries = build(oracle, binary, Path(builddir), logs, env)
            identities = fingerprints(binaries)
            save("READY", binaries=identities, system=platform.platform(), uid=os.getuid())
            for n in range(1, args.rounds + 1):
                pair = out / f"pair-{n}"
                pair.mkdir()
                pick = (n - 1) % 2
                for side in ("go", "rust"):
                    current = {"pair": n, "side": side, "pick": pick}
                    status["runs"].append(current)
                    save("COLLECTING")
                    print(f"{pair.name} {side} starting on new stores, follower index {pick}", flush=True)
                    result = run_group(pair / side, binaries[side], binaries["client"], pick)
                    current["observed"] = result
                    save("COLLECTING")
                    print(f"collected {pair.name} {side} {json.dumps(result, sort_keys=True)}", flush=True)
            check_source(oracle)
            check(fingerprints(binaries) == identities, "a binary changed during collection")
    except NoMonitor as exc:
        save("BLOCKED", reason=str(exc))
        print(f"BLOCKED {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        label = "SDK_FAILURE" if isinstance(exc, SDKFailure) else "COLLECTION_FAILURE"
        save(label, reason=f"{type(exc).__name__}: {exc}")
        raise
    save("COLLECTED")
    print(f"Collected {args.rounds} paired traces. Run receipts.py on {out} to verify.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
