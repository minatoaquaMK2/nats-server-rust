#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Strict single-unit proof replay; reject taints or mere infrastructure failures."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
REQUEST = HERE / "request.json"
SOURCE = "src/mqtt/decision.rs"
ROOT = "inbound_qos2_step"
VERSION = "0.2.0-alpha.18"
SANDBOXES = {"linux_bwrap", "linux_landlock_seccomp"}
PROFILE_FEATURES = ("capture_alpha", "mir_ast", "mir_semantics")


def require(value, label):
    if not value:
        raise SystemExit(label)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def mutate(path):
    """Isolate a single wrong decision from the production source and spec."""
    source = HERE.parent / SOURCE
    content = source.read_bytes()
    old, changed = b"        REPEAT_REC\n", b"        STAGE_AND_REC\n"
    require(content.count(old) == 1, "unexpected mutation anchor")
    target = path / SOURCE
    target.parent.mkdir(parents=True, exist_ok=False)
    target.write_bytes(content.replace(old, changed))
    template = json.loads(REQUEST.read_text())
    template["compilation"]["source_root"] = "."
    for item in template["proof"]["sources"]:
        shutil.copyfile(HERE / item["path"], path / item["path"])
    request = path / "request.json"
    request.write_text(json.dumps(template, indent=2) + "\n")
    return request


def verify(tool, out, name, request):
    dest = out / (name + ".json")
    status = subprocess.run([tool, "verify", "--request", request, "--color", "never",
                             "--receipt-out", dest, "--artifacts", out / (name + "-artifacts")])
    require(dest.is_file(), f"{name}: no receipt (exit {status.returncode})")
    return status.returncode, json.loads(dest.read_text())


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--tool", default="cargo-anneal")
    cli.add_argument("--contained-alpha-profile", action="store_true",
                     help="admit only the three named alpha features; still require an "
                          "untainted receipt with OS containment and kernel replay")
    cli.add_argument("output", type=Path, help="fresh output directory")
    args = cli.parse_args()
    tool = args.tool
    require(subprocess.check_output([tool, "--version"], text=True).split()[-1] == VERSION,
            "incorrect cargo-anneal version")
    out = args.output.resolve()
    out.mkdir(exist_ok=False)
    production = HERE.parent / SOURCE
    original = digest(production)
    lean = {m: digest(HERE / f"{m}.lean") for m in ("Spec", "Proof")}
    exit_code, prod = verify(tool, out, "production", REQUEST)
    require(exit_code == 0 and prod.get("status") == "selected_unit_verified",
            f"not verified: {prod.get('status')} / {prod.get('phase')}")
    require(prod["schema_version"] == 3 and not prod["taint_reasons"], "tainted receipt")
    require(prod["elaboration_sandbox"] in SANDBOXES, "containment not admitted")
    require(prod["sources"] == [{"relative_path": SOURCE, "sha256": original}],
            "wrong input source")
    require(prod["scope"]["kind"] == "selected_unit" and prod["scope"]["roots"] == [ROOT]
            and len(prod["selected"]) == 1 and prod["selected"][0]["path"].split("::")[-1] == ROOT,
            "wrong proof scope")
    audit = prod["audit"]
    require({s["module"]: s["sourceSha256"] for s in audit["sources"]
             if s["module"] in lean} == lean, "wrong Lean inputs")
    require(audit["theorem"] == "Proof.verify" and audit["expected"] == "Expected.claim"
            and audit["specification"] == "Spec.specs"
            and audit["canonicalRoot"] == "Trusted.MirSemantics.UnitTheorem",
            "wrong theorem or specification")
    require(audit["replay"] and audit["exactType"] and not audit["sorryDeclarations"]
            and "con-ron" in audit["kernelsPassed"], "missing exact statement or kernel replay")
    inspect = [tool, "inspect", out / "production.json", "--require-containment",
               "--require-untainted", "--require-kernel-replay", "1",
               "--allowed-axioms", "propext", "--section", "summary"]
    if args.contained_alpha_profile:
        inspect.append("--allow-anneal-unstable=" + ",".join(PROFILE_FEATURES))
    require(subprocess.run(inspect).returncode == 0, "inspection policy rejected receipt")
    mutation = mutate(out / "mutation")
    require(all(digest(mutation.parent / f"{m}.lean") == sha for m, sha in lean.items()),
            "mutant proof inputs diverged")
    code, rejected = verify(tool, out, "mutant", mutation)
    detail = rejected.get("detail", "")
    require(code == 1 and rejected.get("status") == "proof_failed"
            and rejected.get("phase") in {"compile-Proof", "audit"}
            and rejected.get("elaboration_sandbox") in SANDBOXES
            and rejected.get("taint_reasons") == []
            and "Proof.lean" in detail and "rfl" in detail
            and re.search(r"case true\.false\b", detail),
            "expected Lean rejection of a duplicate PUBLISH incorrectly staged again")
    require(digest(production) == original, "production changed during verification")
    print("Policy: " + ("contained alpha" if args.contained_alpha_profile else "strict"))
    print(f"Verified all four input combinations; mutation rejected. SHA-256: {original}")


if __name__ == "__main__":
    main()
