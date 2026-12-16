#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run Rust matcher unit tests and compare the previous & current decisions."""
from itertools import product
from pathlib import Path
import argparse
import os
import shutil
import subprocess
import tempfile

DRIVER = r"""
mod subject;
use std::io::{self,BufRead};
fn main(){
    for pair in io::stdin().lock().lines() {
        let pair=pair.unwrap();
        let (pattern,s)=pair.split_once('\t').unwrap();
        println!("{}",u8::from(subject::matches(pattern,s)));
    }
}
"""


def compile_matcher(dir: Path, source: Path, helper: Path | None) -> Path:
    dir.mkdir()
    shutil.copyfile(source, dir / "subject.rs")
    if helper:
        (dir / "subject").mkdir()
        shutil.copyfile(helper, dir / "subject" / "decision.rs")
    (dir / "main.rs").write_text(DRIVER)
    rustc = os.environ.get("RUSTC", "rustc")

    def build(name, flags):
        bin = dir / name
        subprocess.run(
            [rustc, "--edition", "2021", "-A", "dead_code", "main.rs", *flags, "-o", bin],
            cwd=dir, check=True,
        )
        return bin

    subprocess.run([build("unit", ["--test"])], check=True)
    return build("run", [])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path, help="original subject.rs before extraction")
    parser.add_argument("repo", type=Path, help="NATS Rust checkout")
    args = parser.parse_args()
    inputs = Path(args.repo) / "src"
    with tempfile.TemporaryDirectory() as t:
        tmp = Path(t).resolve()
        old = compile_matcher(tmp / "baseline", args.baseline, None)
        new = compile_matcher(tmp / "production", inputs / "subject.rs",
                              inputs / "subject" / "decision.rs")
        subjects = [".".join(p) for n in range(1, 5)
                    for p in product(["a", "b", "街", "a*"], repeat=n)]
        patterns = [">"]
        for n in range(1, 4):
            for p in product(["a", "b", "街", "a*", "*"], repeat=n):
                patterns.extend([".".join(p), ".".join([*p, ">"])])
        cases = list(product(patterns, subjects))
        request = "".join(f"{p}\t{s}\n" for p, s in cases).encode()
        baseline, prod = [subprocess.check_output([b], input=request).splitlines()
                          for b in [old, new]]
        assert len(prod) == len(baseline) == len(cases)
        for case, a, b in zip(cases, baseline, prod, strict=True):
            if a != b:
                raise RuntimeError(f"matcher behavior changed on {case}: {a} != {b}")
        bindings = dict(zip(cases, prod, strict=True))
        for f, s, expected in [("a.>", "a", b"0"), ("a.>", "a.b", b"1"),
                               ("*.街", "b.街", b"1"), ("a.*", "a.b.街", b"0"),
                               ("a*", "a", b"0"), (">", "a", b"1")]:
            assert bindings[(f, s)] == expected
        print(f"Unchanged matcher behavior on {len(cases)} valid pattern/subject pairs.")


if __name__ == "__main__":
    main()
