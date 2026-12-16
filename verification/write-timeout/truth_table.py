#!/usr/bin/env python3
"""Executable truth table and mutation control only. Not a proof or receipt."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent.parent / "src" / "write_budget" / "decision.rs"
PROGRAM = """
mod decision;
fn main() {
    for policy in [false, true] {
        for progress in [false, true] {
            println!("{}", decision::retry_after_deadline(policy, progress));
        }
    }
}
"""


def sha(data):
    return hashlib.sha256(data).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--rustc", default="rustc")
    a = p.parse_args()
    src = SOURCE.read_bytes()
    original = b"retry_configured && progressed"
    if src.count(original) != 1:
        raise SystemExit("production mutation anchor not unique")
    mutant = src.replace(original, b"retry_configured || progressed")
    rustc = shutil.which(a.rustc)
    if not rustc:
        raise SystemExit("missing Rust compiler")
    report = {
        "method": "compiled exhaustive truth table; NOT Anneal",
        "script_sha256": sha(Path(__file__).read_bytes()),
        "compiler": subprocess.check_output([rustc, "--version"], text=True).strip(),
        "inputs": [[p, q] for p in (False, True) for q in (False, True)],
        "expected": ["false", "false", "false", "true"],
    }
    for key, code in (("production", src), ("mutation", mutant)):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            (work / "decision.rs").write_bytes(code)
            (work / "main.rs").write_text(PROGRAM)
            subprocess.run([rustc, "--edition", "2021", "main.rs", "-o", "trial"],
                           cwd=work, check=True, timeout=30)
            rows = subprocess.check_output([work / "trial"], timeout=5, text=True).splitlines()
            changes = [i for i, (x, y) in enumerate(zip(report["expected"], rows)) if x != y]
            if len(rows) != 4 or changes != ([] if key == "production" else [1, 2]):
                raise SystemExit(f"unexpected output: {key}: {rows!r}")
            report[key] = {"source_sha256": sha(code), "outputs": rows, "mismatches": changes}
    if SOURCE.read_bytes() != src:
        raise SystemExit("production source changed")
    a.report.write_text(json.dumps(report, indent=2) + "\n")
    print("Production truth table matched; both asymmetrical cases rejected the OR mutation.")


if __name__ == "__main__":
    main()
