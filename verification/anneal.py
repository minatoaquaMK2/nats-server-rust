#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run all selected production decision checks. Any blocked gate is a failure."""
from pathlib import Path
import argparse
import hashlib
import json
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
UNITS = {
    "subject": "verification/subject",
    "delivery": "verification/delivery",
    "sequence": "crates/nats-rust-jetstream/proof-sequence",
    "mqtt": "crates/nats-rust-transports/proof-mqtt",
    "write-timeout": "verification/write-timeout",
    "restore": "crates/nats-rust-jetstream/proof-restore",
}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("output", type=Path, help="new results directory")
    ap.add_argument("--tool", default="cargo-anneal")
    ap.add_argument("--contained-alpha-profile", action="store_true",
                    help="explicitly admit only capture_alpha, mir_ast and mir_semantics")
    opts = ap.parse_args()
    dest = opts.output.resolve()
    dest.mkdir(parents=True, exist_ok=False)
    profile = "contained-alpha" if opts.contained_alpha_profile else "strict"
    summary = {"policy": profile, "units": {}}
    for name, folder in UNITS.items():
        work = ROOT / folder
        req = json.loads((work / "request.json").read_text())
        spec = req["compilation"]
        source = (work / spec["source_root"] / spec["crate_root"]).resolve()
        summary["units"][name] = row = {
            "source": str(source.relative_to(ROOT)),
            "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "selected": req["scope"]["roots"],
        }
        output = dest / name
        cmd = [sys.executable, "-B", work / "verify.py", "--tool", opts.tool, output]
        if opts.contained_alpha_profile:
            cmd.append("--contained-alpha-profile")
        with (dest / (name + ".log")).open("wb") as log:
            row["exit"] = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
        receipt = output / "production.json"
        prod = json.loads(receipt.read_text()) if receipt.is_file() else {}
        row["status"] = prod.get("status")
        row["phase"] = prod.get("phase")
        # A subprocess may have generated a positive production receipt but
        # subsequently failed inspection or a negative control. Never promote it.
        ok = (row["exit"] == 0 and row["status"] == "selected_unit_verified"
              and prod.get("taint_reasons") == []
              and prod.get("elaboration_sandbox") in {"linux_bwrap", "linux_landlock_seccomp"})
        row["gate"] = "PASS" if ok else "BLOCKED" if row["phase"] == "sandbox" else "FAILED"
        print(profile, name, row["gate"], row["status"], row["phase"], flush=True)
    summary["pass"] = all(row["gate"] == "PASS" for row in summary["units"].values())
    (dest / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    raise SystemExit(0 if summary["pass"] else 1)


if __name__ == "__main__":
    main()
