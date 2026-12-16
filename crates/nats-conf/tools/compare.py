#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compare the Rust frontend to the pinned upstream Go conf package.

Uses no actual server, listeners, user config or production environment. Both
parsers run on the same public files. The report never prints parsed values.
"""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile

HERE = Path(__file__).resolve().parents[1]
PIN = "0045630c9d65e23d6173642b071d4c5d78d0de87"


def check(label, inputs, go, rust, env):
    paths = "".join(f"{p}\n" for p in inputs).encode()

    def run(cmd):
        result = subprocess.run(
            [cmd], env=env, input=paths, stdout=subprocess.PIPE, timeout=30, check=True
        )
        data = result.stdout.split(b"\n")
        if data.pop() or len(data) != len(inputs):
            raise RuntimeError(f"{cmd}: invalid result count")
        return data

    matched = rejected = 0
    for file, base, trial in zip(inputs, run(go), run(rust), strict=True):
        if b"error" in (base, trial):
            if trial != base:
                print(f"  {file.name}: only {'Go' if base == b'error' else 'Rust'} rejected")
                continue
            rejected += 1
        else:
            digest, types, pos, canon = base.split(b"\t", 3)
            trial_types, trial_pos, trial_canon = trial.split(b"\t", 2)
            trial_hash = b"sha256:" + hashlib.sha256(trial_canon + b"\n").hexdigest().encode()
            diffs = [
                name for name, ok in (
                    ("values", canon == trial_canon),
                    ("types", types == trial_types),
                    ("locations/variable flags", pos == trial_pos),
                    ("digest", digest == trial_hash),
                ) if not ok
            ]
            if diffs:
                print(f"  {file.name}: differs in {', '.join(diffs)}")
                continue
        matched += 1
    print(f"{label}: matched {matched}/{len(inputs)} ({matched-rejected} accepted, {rejected} rejected by both)")
    return matched == len(inputs)


def main():
    arg = argparse.ArgumentParser(description=__doc__)
    arg.add_argument("upstream", type=Path, help="unmodified checkout of nats-server v2.15.4")
    args = arg.parse_args()
    src = args.upstream.resolve()
    git = ["git", "-C", str(src)]
    if subprocess.check_output([*git, "rev-parse", "HEAD"]).decode().strip() != PIN:
        arg.error(f"expected upstream commit {PIN}")
    subprocess.run([*git, "diff", "--quiet", "HEAD", "--", "conf", "*.conf"], check=True)
    fixtures = [
        src / s for s in subprocess.check_output([*git, "ls-files", "*.conf"]).decode().splitlines()
    ]
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td).resolve()
        go = tmp / "oracle"
        subprocess.run(
            ["go", "build", "-mod=readonly", "-o", go, HERE / "tools" / "oracle.go"],
            cwd=src, check=True, env=dict(os.environ, GOWORK="off", GOTOOLCHAIN="local")
        )
        subprocess.run(
            ["cargo", "build", "--offline", "--example", "conf_probe", "--target-dir", tmp / "target"],
            cwd=HERE, check=True,
        )
        rust = tmp / "target" / "debug" / "examples" / "conf_probe"
        vectors = tmp / "vectors"
        vectors.mkdir()
        subprocess.run([go, "--vectors", vectors, src / "conf" / "lex_test.go"], check=True)
        # These trusted test fixtures deliberately use includes relative to their source.
        (vectors / "users.conf").write_text("users: [{ user: demo }]\n")
        env = {k: os.environ[k] for k in ("LD_LIBRARY_PATH",) if k in os.environ}
        ok = check("tracked .conf files", fixtures, go, rust, env)
        ok &= check("literal upstream lexer inputs", sorted(vectors.glob("lex-*.conf")), go, rust, env)
        return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
