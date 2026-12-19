#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Use the real Go predicates without editing the oracle or the release binary."""
from pathlib import Path
import argparse
import os
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "go-r3-client"))
from run import PINS, SDK, VERSION, digest, write

FILES = {
    **PINS,
    "server/raft.go": "f49ed931442902c6a470c9a00b03ef7b7cc6049844d44a05fd48b70530db99a3",
    "server/jetstream_cluster.go": "7314062019d35ddbbc268142e9ec2ad3da2cf19f801394399e210b28866089ce",
    "server/jetstream_api.go": "c0761af64c9481d29557b1be41f38f8298ef17a8b273c0562559657b311af3b9",
    "server/monitor.go": "16c380f5e44d5732466b0487ef2b1f7dc075f51a67c3225f43108cccc5b997bc",
}


def require(ok, why):
    if not ok:
        raise ValueError(why)


def prepare(root, out, live=False):
    root = root.resolve(strict=True)
    require(all(digest(root / f) == wanted for f, wanted in FILES.items()), "unexpected Go oracle")
    write(out / "go-source.json", FILES)
    env = dict(os.environ, CGO_ENABLED="0", GOFLAGS="", GOWORK="off", GOENV="off", GOPROXY="off",
               GOTOOLCHAIN="local", GOPRIVATE="", GONOPROXY="none", GOVCS="*:off")

    def run(name, *args):
        with (out / (name + ".log")).open("xb") as log:
            cmd = ["go", *args]
            write(out / (name + ".argv.json"), cmd)
            subprocess.run(cmd, cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=360)
        return (out / (name + ".log")).read_text()

    require("go1.27.5 " in run("version", "version"), "requires Go 1.27.5")
    if not live:
        target = root / "server/r3_read_authority_test.go"
        require(not target.exists(), "overlay path in use")
        overlay = out / "overlay.json"
        # Upstream jetstream_helpers_test.go:init changes the timers to 5s/200ms.
        # Compile the release package plus this one test, with no test initializers.
        replace = {str(p): "" for p in sorted(target.parent.glob("*_test.go"))}
        replace[str(target)] = str(HERE / "oracle/authority_test.go")
        write(overlay, {"Replace": replace})
        log = run("predicates", "test", "-overlay=" + str(overlay), "-mod=readonly", "-count=1",
                  "-timeout=45s", "-run=^TestR3ReadAuthority$", "-v", "./server")
        require("--- PASS: TestR3ReadAuthority " in log, "oracle test absent")
        print(log, end="")
        return
    flags = ["build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-o"]
    run("server", *flags, str(out / "go-server"), ".")
    run("client", *flags, str(out / "client"), str(HERE / "sample.go"))
    require(f"\tdep\t{SDK}\t{VERSION}\t" in run("client-version", "version", "-m", str(out / "client")),
            "unverified SDK version")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("oracle", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    args.out.mkdir(mode=0o700, parents=True)
    prepare(args.oracle, args.out.resolve())
