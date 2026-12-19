#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Regression-test evidence checks on private in-memory copies of a completed pair."""
import argparse
from copy import deepcopy
import json
from pathlib import Path
from unittest.mock import patch

from compare import compare, check, FIELDS


def controls(directory):
    compare(directory)
    count = 0
    original = Path.read_bytes

    def reject(path, edit, reason):
        nonlocal count
        rows = [json.loads(x) for x in original(path).splitlines()] if path.suffix == ".ndjson" else [
            json.loads(original(path))]
        changed = deepcopy(rows)
        edit(changed)
        check(rows != changed, f"unchanged control {reason}")
        data = b"".join(json.dumps(r).encode() + b"\n" for r in changed)
        with patch.object(Path, "read_bytes", lambda p: data if p == path else original(p)):
            try:
                compare(directory)
            except ValueError as err:
                check(reason in str(err), f"wrong rejection for {reason}: {err}")
                count += 1
                return
        raise ValueError(f"accepted {reason}")

    for side in ("go", "rust"):
        folder = directory / side
        after = folder / "resume.ndjson"
        reject(after, lambda r: r[0]["bound"].update(Created=["changed", "changed"]), "saved state differs")
        reject(after, lambda r: r[1].update(body="other"), "delivery order or content")
        reject(after, lambda r: r[1].update(reader="WORK"), "delivery order or content")
        reject(after, lambda r: r[1]["snapshot"].update(StreamCreated="changed"), "identity changed")
        reject(after, lambda r: r.pop(), "trace length")
        reject(folder / "before.ndjson", lambda r: r[1].update(published=1), "PubAck 2")
        reject(folder / "before-processes.json", lambda r: r[0]["voters"][1].update(forced=True), "clean stop")
        reject(folder / "stores.json", lambda r: r[0].update(B=r[0]["A"]), "three stores")
        for index in range(2):
            for field in FIELDS:
                def wrong_position(r):
                    r[1]["snapshot"]["Positions"][index][field] += 1
                reject(after, wrong_position, field)
    check(count == 40, f"missing controls: {count}")
    print(f"PASS {count} evidence controls on {directory.name}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("run", type=Path)
    controls(ap.parse_args().run)
