#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the production MIR theorem and two independently captured negative controls.

The normal path requires a clean contained receipt. An explicitly selected
local diagnostic on reviewed files is never a passing assurance gate (exit 3).
"""
import argparse
import hashlib
import json
import subprocess
from pathlib import Path

PIN = "0.2.0-alpha.18"
SOURCE = "src/sequence_step.rs"
ENTRY = "sequence_step"
SANDBOXES = {"linux_bwrap", "linux_landlock_seccomp"}
MUTATIONS = {
    "inverted_guard": ("expected != current", "expected == current", "evalStep"),
    "skipped_sequence": ("current + 1", "current + 2", "evalRvalue"),
}


def require(condition, reason):
    if not condition:
        raise SystemExit(reason)


def run(tool, output, name, request, local):
    receipt = output / f"{name}.json"
    cmd = [tool, "verify", "--request", request, "--color", "never",
           "--receipt-out", receipt, "--artifacts", output / f"{name}-artifacts"]
    if local:
        cmd.append("--allow-unsandboxed-elaboration")
    proc = subprocess.run(cmd, check=False)
    require(receipt.exists(), f"{name}: no receipt, tool exit {proc.returncode}")
    result = json.loads(receipt.read_text())
    require(result["schema_version"] == 3, "unsupported receipt schema")
    if result.get("phase") == "sandbox":
        raise SystemExit("Containment unavailable. No assurance result.")
    if local:
        require(result["taint_reasons"] == ["unsandboxed_elaboration"] and
                result["elaboration_sandbox"] == "none", "unexpected diagnostic environment")
    else:
        require(not result["taint_reasons"] and result["elaboration_sandbox"] in SANDBOXES,
                "containment not established")
    return proc.returncode, result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path, help="fresh output directory")
    p.add_argument("--tool", default="cargo-anneal")
    p.add_argument("--local-diagnostic", action="store_true",
                   help="only for audited local inputs: no elaborator containment; exits 3")
    args = p.parse_args()
    version = subprocess.check_output([args.tool, "--version"], text=True).split()[-1]
    require(version == PIN, f"expected cargo-anneal {PIN}; got {version}")
    output = args.output.resolve()
    output.mkdir(exist_ok=False)
    here = Path(__file__).resolve().parent
    request = here / "request.json"
    src = here.parent / SOURCE
    original = src.read_bytes()
    sha = hashlib.sha256(original).hexdigest()
    rc, result = run(args.tool, output, "production", request, args.local_diagnostic)
    status = "tainted_selected_unit_verified" if args.local_diagnostic else "selected_unit_verified"
    require(rc == 0 and result["status"] == status, f"production: {result['status']}")
    require(result["scope"] == {"kind": "selected_unit", "roots": [ENTRY]}, "wrong scope")
    require([r["path"] for r in result["selected"]] == [ENTRY], "wrong selected unit")
    require(result["sources"] == [{"relative_path": SOURCE, "sha256": sha}], "source mismatch")
    audit = result["audit"]
    require(audit["replay"] and audit["exactType"] and not audit["sorryDeclarations"],
            "missing exact kernel replay or proof contains a hole")
    require("con-ron" in audit["kernelsPassed"], "expected con-ron replay")
    for name, (good, bad, evidence) in MUTATIONS.items():
        d = output / f"{name}-input"
        mutated = d / SOURCE
        mutated.parent.mkdir(parents=True)
        require(original.count(good.encode()) == 1, "ambiguous mutation location")
        mutated.write_bytes(original.replace(good.encode(), bad.encode()))
        tpl = json.loads(request.read_text())
        tpl["compilation"]["source_root"] = "."
        tpl["proof"]["source_root"] = "."
        for item in tpl["proof"]["sources"]:
            path = item["path"]
            (d / path).write_bytes((here / path).read_bytes())
        fixture = d / "request.json"
        fixture.write_text(json.dumps(tpl, indent=2) + "\n")
        rc, rejected = run(args.tool, output, name, fixture, args.local_diagnostic)
        require(rc == 1 and rejected["status"] == "proof_failed" and
                rejected["phase"] in {"compile-Proof", "audit"} and
                "Proof.lean" in rejected["detail"] and evidence in rejected["detail"],
                f"{name}: expected semantic proof failure; got {rejected['status']}")
        print(f"Negative control {name}: rejected during proof checking.")
    require(src.read_bytes() == original, "production input changed")
    print(f"Source {sha}; actual replay kernels: {audit['kernelsPassed']}.")
    if args.local_diagnostic:
        print("TAINTED local experiment. Not a passing assurance gate.")
        raise SystemExit(3)
    print("Contained selected-unit verification and both mutation checks passed.")


if __name__ == "__main__":
    main()
