#!/usr/bin/env python3
"""Render a validation and alias-effect matrix from one frozen build's reports."""
from __future__ import annotations

import argparse
import collections
import json
import re
from pathlib import Path

from config_surface import examples
from fetch_oracle import COMMIT, ORACLE_SHA, HERE
from option_surface import flag
from parity import digest, harness_digest
from wire import check, same

LINK = "https://github.com/nats-io/nats-server/blob/" + COMMIT + "/server/opts.go#L"


def load(path):
    data = json.loads(path.read_text())
    same(data["mode"], "differential")
    same(data["commit"], COMMIT)
    same(data["oracle_sha256"], ORACLE_SHA)
    same(data["harness_sha256"], harness_digest())
    check(re.fullmatch(r"[0-9a-f]{64}", data["rust_sha256"]) and data["rust_sha256"] != ORACLE_SHA,
          "candidate SHA")
    rows = data["cases"]
    same(dict(collections.Counter(r["verdict"] for r in rows.values())), data["counts"])
    for key, row in rows.items():
        check("observed" in row["reference"], f"failed baseline: {key}")
        actual = ("CANDIDATE_ERROR" if "error" in row["candidate"] else
                  "MATCH" if row["candidate"]["observed"] == row["reference"]["observed"] else "DIFFERENT")
        same(actual, row["verdict"], key)
    return data


def status(row):
    if row["verdict"] == "MATCH":
        return "Match"
    if row["verdict"] == "DIFFERENT":
        return "Output differs"
    error = row["candidate"]["error"]
    if "unsupported option:" in error:
        return "Unsupported flag"
    if "unknown or unsupported field" in error:
        return "Rejected field"
    if "cluster requires an explicit nonempty name" in error:
        return "Requires explicit cluster name"
    if "mixed TLS/plaintext listeners" in error:
        return "Mixed listener unsupported"
    return "Failed; inspect JSON"


def render(path, effects):
    idx = json.loads((HERE / "inventory.json").read_text())
    opts = load(path)
    same(opts["option_surface_sha256"], digest(HERE / "option_surface.py"))
    same(opts["config_surface_sha256"], digest(HERE / "config_surface.py"))
    same(opts["inventory_sha256"], digest(HERE / "inventory.json"))
    live = load(effects)
    same(live["alias_runtime_sha256"], digest(HERE / "alias_runtime.py"))
    same(opts["rust_sha256"], live["rust_sha256"], "both reports must use the same binary")
    settings = examples(idx)
    flags = idx["cli_registrations"]
    rows = opts["cases"]
    expected = {"options." + r["name"] for r in flags} | {"settings." + key for key in settings}
    same(set(rows), expected, "complete option and config reports required")
    aliases = {"mappings", "maps", "http_port", "monitor_port", "store_dir", "storedir", "pidfile",
               "pid_file", "system_account", "system", "no_system_account", "no_system", "no_sys_acc"}
    same(set(live["cases"]), {"effect." + key for key in aliases}, "complete live alias set")
    q = chr(96)
    lines = ["# Validation and alias effects", "", "Candidate SHA-256: " + q + opts["rust_sha256"] + q,
             "", "These are individual fixture results, **not** full feature or production readiness scores. "
             "They are not part of the fixed 137 checks. "
             "See [scope and reproduction](OPTION_SURFACE.md).", ""]
    for label, prefix in [("CLI", "options"), ("Top-level config", "settings")]:
        tally = collections.Counter(status(row) for k, row in rows.items() if k.startswith(prefix + "."))
        lines.append("- " + label + ": " + "; ".join(f"{k}: {v}" for k, v in sorted(tally.items())) + ".")
    tally = collections.Counter(status(row) for row in live["cases"].values())
    lines.extend(["- Live alias checks: " + "; ".join(f"{k}: {v}" for k, v in sorted(tally.items())) + ".",
                  "", "## CLI invocations", "", "| Name | Check | Outcome | Source |", "|---|---|---|---|"])
    for registration in flags:
        name = registration["name"]
        row = rows["options." + name]
        mode = row["reference"]["observed"]["mode"]
        loc = registration["line"]
        lines.append(f"| {q}{flag(name)}{q} | {mode} | {status(row)} | [{loc}]({LINK}{loc}) |")
    lines.extend(["", "## Configuration names", "",
                  "One row per top-level name. A neutral example is a name-recognition test, not an "
                  "active operator, resolver, logging or security-policy test. An empty live-effect cell "
                  "means that only validation, not the runtime effect, was measured here.",
                  "", "| Name | Group | Example | Validation | Live effect | Source |", "|---|---|---|---|---|---|"])
    for key, fixture in settings.items():
        loc = fixture["line"]
        mode = "Neutral" if fixture["neutral_fixture"] else "Configured"
        effect = live["cases"].get("effect." + key)
        result = status(rows["settings." + key])
        lines.append(f"| {q}{key}{q} | {fixture['top_level']} | {mode} | {result} | "
                     f"{status(effect) if effect else ''} | [{loc}]({LINK}{loc}) |")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("options", type=Path)
    p.add_argument("effects", type=Path)
    p.add_argument("markdown", type=Path)
    args = p.parse_args()
    args.markdown.write_text(render(args.options, args.effects))
