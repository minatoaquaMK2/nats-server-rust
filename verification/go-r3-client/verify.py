#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the pinned SDK, run logic tests, then compare fresh Linux R3 groups sequentially."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile

from compare import PIN, compare, check
from run import HERE, PINS, SDK, VERSION, digest, write
from test_compare import controls

MODULE_PIN = "h1:y+DZoD1oBOYfZTU681eTUiUjI0vbqYGixNVFHcjHJ0k="
REVISION = "6068694d76fcf1f12bdf1e7383876aa5a3928421"
GO_SOURCE = "7cd05a05457a3496bd1c31f6da3383f639131555d62216f66a58b79325570628"
FILES = ["client.go", "positions.go", "positions_test.go", "contract_test.go"]


def pins(directory):
    for name, value in PINS.items():
        check(digest(directory / name) == value, f"expected the pinned v2.15.4 {name}")


def check_source(directory):
    """Identify every file by relative path and content in the pinned reference source."""
    manifest = sha256()
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory)
        if ".git" in relative.parts:
            continue
        check(not path.is_symlink(), f"expected a clean Go source extraction, found {relative}")
        if path.is_file():
            manifest.update(relative.as_posix().encode() + b"\0" + sha256(path.read_bytes()).digest())
    check(manifest.hexdigest() == GO_SOURCE, "expected pristine sources of Go server 0045630c9d65")


def prepare(root, output, download):
    pins(root)
    env = dict(os.environ, GOWORK="off", GOENV="off", GOFLAGS="", CGO_ENABLED="0",
               GOPROXY="https://proxy.golang.org" if download else "off",
               GONOPROXY="none", GONOSUMDB="none", GOPRIVATE="", GOVCS="*:off",
               GOSUMDB="sum.golang.org")
    with tempfile.TemporaryDirectory(prefix="r3-go-") as temp:
        work = Path(temp)
        for name in PINS:
            shutil.copyfile(root / name, work / name)

        def go(label, *argv):
            cmd = ["go", *argv]
            log = output / (label + ".log")
            with log.open("xb") as f, (output / (label + ".stderr")).open("xb") as err:
                result = subprocess.run(cmd, cwd=work, env=env, stdout=f, stderr=err, timeout=360)
            write(output / (label + ".json"), {"command": [str(x) for x in cmd],
                  "exit": result.returncode, "proxy": env["GOPROXY"]})
            check(result.returncode == 0, f"go {label} failed, see {log} and {label}.stderr")
            return log.read_text()

        version = go("version", "env", "GOVERSION").strip()
        check(version == "go1.27.5", f"need go1.27.5, found {version}")
        meta = json.loads(go("sdk", "mod", "download", "-json", SDK + "@" + VERSION))
        check((meta["Path"], meta["Version"], meta["Sum"], meta["GoModSum"])
              == (SDK, VERSION, PIN, MODULE_PIN), "nats.go module mismatch")
        origin = meta.get("Origin", {}).get("Hash")
        check(not origin or origin == REVISION, "nats.go origin mismatch")
        if download:
            go("modules", "mod", "download")
        env["GOPROXY"] = "off"
        go("verify", "mod", "verify")
        sources = [HERE / name for name in FILES]
        go("tests", "test", "-mod=readonly", "-count=1", "-v", *sources)
        go("vet", "vet", "-mod=readonly", *sources)
        pins(work)
        pins(root)
        print(f"PASS {version} {SDK}@{VERSION} sums, Go checks and vet", flush=True)
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path, help="pinned v2.15.4 server sources")
    parser.add_argument("out", type=Path, help="new directory")
    parser.add_argument("--rust", type=Path, help="default Rust server binary")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--download", action="store_true", help="allow public Go proxy for preparation only")
    parser.add_argument("--prepare-only", action="store_true", help="stop before starting any brokers")
    args = parser.parse_args()
    if args.rounds < 1 or (not args.rust and not args.prepare_only):
        parser.error("positive --rounds and either --rust or --prepare-only required")
    os.umask(0o077)
    root, output = args.oracle.resolve(strict=True), args.out.resolve()
    check(not output.is_relative_to(root), "use an output directory outside the oracle")
    check_source(root)
    output.mkdir(parents=True)
    write(output / "reference.json", {"source": GO_SOURCE, "pins": PINS})
    env = prepare(root, output, args.download)
    if args.prepare_only:
        print("PREPARED only, no live result")
        return 0
    if platform.system() != "Linux" or os.getuid() == 0:
        print("BLOCKED: use unprivileged Linux for the live comparison")
        return 2
    binary = args.rust.resolve(strict=True)
    witness, pairs = None, []
    for n in range(1, args.rounds + 1):
        current = output / f"paired-{n}"
        cmd = [sys.executable, "-Bu", HERE / "run.py", root, current, "--rust", binary]
        result = subprocess.run(cmd, env=env)
        if result.returncode:
            return result.returncode
        actual = compare(current)
        if n == 1:
            controls(current)
        check(actual["rust_sha256"] == digest(binary), "different Rust binary")
        check(witness is None or witness == actual, f"round {n} binaries or observations changed")
        witness = actual
        pairs.append(current.name)
        write(output / f"verified-{n}.json", actual)
        print(f"MATCH {current.name} cold resume on the same stores", flush=True)
    check_source(root)
    write(output / "matched.json", {"runs": pairs, **witness})
    print(f"PASS {len(pairs)}/{args.rounds} pairs")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as e:
        raise SystemExit(f"FAIL {e}") from e
