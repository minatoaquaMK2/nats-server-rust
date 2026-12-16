#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the pinned production proof and a non-vacuity mutation in fresh paths.

Install cargo-anneal 0.2.0-alpha.18 and its pinned toolchain with "setup"
before calling this script. Never disables containment or relaxes proof checks.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess

VERSION = "0.2.0-alpha.18"
SOURCE = "src/write_budget/decision.rs"
MODULE = "retry_after_deadline"
SANDBOXES = {"linux_bwrap", "linux_landlock_seccomp"}


def gate(ok, message):
    if not ok:
        raise SystemExit(message)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify(tool, req, output, name):
    receipt = output / f"{name}.json"
    run = subprocess.run([
        tool, "verify", "--request", req, "--color", "never",
        "--receipt-out", receipt, "--artifacts", output / f"{name}-artifacts",
    ], check=False)
    gate(receipt.is_file(), f"{name}: no receipt (exit {run.returncode})")
    return run.returncode, json.loads(receipt.read_text())


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--tool", default="cargo-anneal", help="path to pinned cargo-anneal")
    cli.add_argument("output", type=Path, help="fresh output directory")
    cli.add_argument("--contained-alpha-profile", action="store_true",
                     help="admit only capture_alpha, mir_ast, mir_semantics; still require "
                          "OS containment, an untainted receipt and kernel replay")
    args = cli.parse_args()
    version = subprocess.check_output([args.tool, "--version"], text=True).strip()
    gate(version.split()[-1] == VERSION, f"expected {VERSION}; got {version}")
    output = args.output.resolve()
    output.mkdir(exist_ok=False)
    here = Path(__file__).resolve().parent
    req = here / "request.json"
    tpl = json.loads(req.read_text())
    base = (here / tpl["compilation"]["source_root"]).resolve()
    src = base / SOURCE
    production_sha = digest(src)

    code, prod = verify(args.tool, req, output, "production")
    gate(code == 0 and prod.get("status") == "selected_unit_verified",
         f"production did not verify: {prod.get('status')} / {prod.get('phase')}")
    gate(prod.get("schema_version") == 3 and not prod["taint_reasons"],
         "expected a clean v3 receipt")
    gate(prod.get("elaboration_sandbox") in SANDBOXES, "sandbox not admitted")
    gate(prod["scope"]["kind"] == "selected_unit" and prod["scope"]["roots"] == [MODULE],
         "verified scope differs from production retry_after_deadline")
    gate(len(prod["selected"]) == 1 and prod["selected"][0]["path"].split("::")[-1] == MODULE,
         "unexpected captured function set")
    gate(prod["sources"] == [{"relative_path": SOURCE, "sha256": production_sha}],
         "receipt is not bound to the production source")
    audit = prod["audit"]
    gate(audit["replay"] and audit["exactType"] and not audit["sorryDeclarations"],
         "exact statement kernel replay not demonstrated")
    kernels = set(audit.get("kernelsPassed", []))
    gate("con-ron" in kernels, "expected pinned con-ron kernel replay")
    lean = {m: hashlib.sha256((here / f"{m}.lean").read_bytes()).hexdigest()
            for m in ("Spec", "Proof")}
    gate({s["module"]: s["sourceSha256"] for s in audit["sources"]
          if s["module"] in lean} == lean, "verified Lean inputs differ")
    gate(audit["theorem"] == "Proof.verify" and audit["expected"] == "Expected.claim"
         and audit["specification"] == "Spec.specs"
         and audit["canonicalRoot"] == "Trusted.MirSemantics.UnitTheorem",
         "wrong theorem or specification")
    inspect = [args.tool, "inspect", output / "production.json", "--require-containment",
               "--require-untainted", "--require-kernel-replay", "1",
               "--allowed-axioms", "propext", "--section", "summary"]
    if args.contained_alpha_profile:
        inspect.append("--allow-anneal-unstable=capture_alpha,mir_ast,mir_semantics")
    gate(subprocess.run(inspect).returncode == 0, "inspection policy rejected receipt")
    print("Inspection policy:", "contained alpha" if args.contained_alpha_profile else "strict")

    # Change one outcome in an isolated copy, never in the product file.
    mutation = output / "mutation"
    mutation.mkdir()
    mutated = mutation / SOURCE
    mutated.parent.mkdir(parents=True)
    text = src.read_bytes()
    old, wrong = b"retry_configured && progressed", b"retry_configured || progressed"
    gate(text.count(old) == 1, "mutation anchor is ambiguous")
    mutated.write_bytes(text.replace(old, wrong))
    for file in tpl["proof"]["sources"]:
        path = file["path"]
        shutil.copyfile(here / path, mutation / path)
    tpl["compilation"]["source_root"] = "."
    tpl["proof"]["source_root"] = "."
    mutation_request = mutation / "request.json"
    mutation_request.write_text(json.dumps(tpl, indent=2) + "\n")
    code, rejected = verify(args.tool, mutation_request, output, "mutant")
    gate(code == 1 and rejected.get("status") == "proof_failed"
         and rejected.get("phase") in {"compile-Proof", "audit"}
         and rejected.get("elaboration_sandbox") in SANDBOXES
         and rejected.get("taint_reasons") == []
         and "Proof.lean" in rejected.get("detail", "")
         and "rfl" in rejected.get("detail", ""),
         f"wanted theorem rejection, observed {rejected.get('status')} / {rejected.get('phase')}")
    cases = set(re.findall(
        r"case (true\.false|false\.true)", rejected["detail"]
    ))
    gate(cases == {"true.false", "false.true"}, "expected both asymmetric flags to change")
    gate(digest(src) == production_sha, "production input changed during verification")
    print(f"Production proof verified for all four flag combinations ({production_sha}).")
    print(f"Kernel replay: {', '.join(audit['kernelsPassed'])}. Mutation rejected by Lean.")


if __name__ == "__main__":
    main()
