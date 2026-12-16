#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the production MIR theorem and two independently captured negative controls.

Both profiles require a clean contained receipt. The optional contained-alpha
inspection profile admits exactly three experimental features, not taint.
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


def run(tool, output, name, request):
    receipt = output / f"{name}.json"
    cmd = [tool, "verify", "--request", request, "--color", "never",
           "--receipt-out", receipt, "--artifacts", output / f"{name}-artifacts"]
    proc = subprocess.run(cmd, check=False)
    require(receipt.exists(), f"{name}: no receipt, tool exit {proc.returncode}")
    result = json.loads(receipt.read_text())
    require(result["schema_version"] == 3, "unsupported receipt schema")
    if result.get("phase") == "sandbox":
        raise SystemExit("Containment unavailable. No assurance result.")
    require(result["taint_reasons"] == [] and result["elaboration_sandbox"] in SANDBOXES,
            "containment not established")
    return proc.returncode, result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path, help="fresh output directory")
    p.add_argument("--tool", default="cargo-anneal")
    p.add_argument("--contained-alpha-profile", action="store_true",
                     help="admit only capture_alpha, mir_ast, mir_semantics; still require "
                          "OS containment, an untainted receipt and kernel replay")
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
    rc, result = run(args.tool, output, "production", request)
    require(rc == 0 and result["status"] == "selected_unit_verified", f"production: {result['status']}")
    require(result["scope"] == {"kind": "selected_unit", "roots": [ENTRY]}, "wrong scope")
    require([r["path"] for r in result["selected"]] == [ENTRY], "wrong selected unit")
    require(result["sources"] == [{"relative_path": SOURCE, "sha256": sha}], "source mismatch")
    audit = result["audit"]
    require(audit["replay"] and audit["exactType"] and not audit["sorryDeclarations"],
            "missing exact kernel replay or proof contains a hole")
    require("con-ron" in audit["kernelsPassed"], "expected con-ron replay")
    lean = {m: hashlib.sha256((here / f"{m}.lean").read_bytes()).hexdigest()
            for m in ("Spec", "Proof")}
    require({s["module"]: s["sourceSha256"] for s in audit["sources"]
          if s["module"] in lean} == lean, "verified Lean inputs differ")
    require(audit["theorem"] == "Proof.verify" and audit["expected"] == "Expected.claim"
         and audit["specification"] == "Spec.specs"
         and audit["canonicalRoot"] == "Trusted.MirSemantics.UnitTheorem",
         "wrong theorem or specification")
    inspect = [args.tool, "inspect", output / "production.json", "--require-containment",
               "--require-untainted", "--require-kernel-replay", "1",
               "--allowed-axioms", "Quot.sound,propext", "--section", "summary"]
    if args.contained_alpha_profile:
        inspect.append("--allow-anneal-unstable=capture_alpha,mir_ast,mir_semantics")
    require(subprocess.run(inspect).returncode == 0, "inspection policy rejected receipt")
    print("Inspection policy:", "contained alpha" if args.contained_alpha_profile else "strict")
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
        rc, rejected = run(args.tool, output, name, fixture)
        require(rc == 1 and rejected["status"] == "proof_failed" and
                rejected["phase"] in {"compile-Proof", "audit"} and
                "Proof.lean" in rejected["detail"] and evidence in rejected["detail"],
                f"{name}: expected semantic proof failure; got {rejected['status']}")
        print(f"Negative control {name}: rejected during proof checking.")
    require(src.read_bytes() == original, "production input changed")
    print(f"Source {sha}; actual replay kernels: {audit['kernelsPassed']}.")
    print("Contained selected-unit verification and both mutation checks passed.")


if __name__ == "__main__":
    main()
