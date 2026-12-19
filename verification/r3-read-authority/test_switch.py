#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline receipt checks. Change one fact in memory, never a broker or network."""
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from switch_score import from_wire, only, score, where
from history import classify


class Transport(unittest.TestCase):
    def test_post_commit_cut_uses_invocation_time(self):
        view = dict(node="B", status="ok", method="stream", position=[5, 1, 5, 1], leader="B", start=11, ns=14)
        self.assertEqual(classify(view, "B", 10, 20), "prior image with old label")
        for change in (dict(start=10), dict(start=9), dict(ns=20), dict(node="C")):
            with self.assertRaisesRegex(ValueError, "not a post-commit"):
                classify(view | change, "B", 10, 20)
        self.assertEqual(classify(view | dict(leader=""), "B", 10, 20), "prior image without leader")
        self.assertEqual(classify(view | dict(status="TimeoutError"), "B", 10, 20), "other failure")
        with self.assertRaisesRegex(ValueError, "new state"):
            classify(view | dict(position=[6, 1, 6, 1]), "B", 10, 20)

    def test_absence_and_timeout_are_distinct_from_jetstream_refusal(self):
        view = dict(node="A", client=1, start=10, ns=20, method="stream", sent=1)
        call = dict(node="A", client=1, ns=11, direction="out",
                    subject="$JS.API.STREAM.INFO.CASE", reply="issued")
        empty = dict(node="A", client=1, ns=15, direction="in", subject="issued",
                     data="", headers="NATS/1.0 503\r\n\r\n")
        self.assertEqual(from_wire([call], dict(view, status="TimeoutError")), "TimeoutError")
        data = [call, empty]
        self.assertEqual(from_wire(data, dict(view, status="NoRespondersError")), "NoRespondersError")
        with self.assertRaisesRegex(ValueError, "reply marked missing"):
            from_wire(data, dict(view, status="TimeoutError"))
        with self.assertRaisesRegex(ValueError, "no responder mismatch"):
            from_wire([call], dict(view, status="NoRespondersError"))


class Switch(unittest.TestCase):
    def test_complete_run(self):
        runs = int((BASE / "runs").read_text())
        self.assertGreaterEqual(runs, 1)
        boots = set()
        binaries = {}
        for number in range(1, runs+1):
            for kind in ("go", "candidate"):
                for method in ("stream", "consumer"):
                    name = f"{number}-{kind}-{method}"
                    with self.subTest(case=name):
                        folder = BASE / name
                        self.assertEqual((BASE / (name+".rc")).read_text().strip(), "0")
                        self.assertFalse((folder / "failure.log").exists())
                        rows = list(map(json.loads, (folder / "steps.jsonl").read_text().splitlines()))
                        driver = only(rows, step="controller")
                        boots.add(driver["boot"])
                        self.assertEqual(driver["sha256"], binaries.setdefault(kind, driver["sha256"]))
                        result = score(folder)
                        self.assertEqual(result, json.loads((folder / "score.json").read_text()))
                        self.assertEqual((result["program"], result["target"]), (kind, method))
        self.assertEqual(len(boots), 1)
        self.assertEqual(len(set(binaries.values())), 2)

    def corrupt(self, file, change, reason):
        root = BASE / "1-candidate-stream"
        target = root / (file + ".jsonl")
        rows = list(map(json.loads, target.read_text().splitlines()))
        change(rows)
        original = Path.read_text

        def substitute(path, *a, **kw):
            if path == target:
                return "\n".join(map(json.dumps, rows))
            return original(path, *a, **kw)

        with self.assertRaisesRegex(ValueError, reason):
            with patch.object(Path, "read_text", substitute):
                score(root)

    def test_client_links_not_cut(self):
        self.corrupt("steps", lambda r: where(r, step="switch")[-1]["drops"].__setitem__(1, 1),
                     "unexpected drops")

    def test_bidirectional_partition(self):
        def remove(r):
            _, cut, healed = where(r, step="switch")
            old = ord(cut["isolated"]) - 64
            link = old * 4 + (1 if old != 1 else 2)
            healed["drops"][link] = cut["drops"][link]
        self.corrupt("steps", remove, "unexpected drops")

    def test_unchanged_client(self):
        self.corrupt("steps", lambda r: where(r, step="continuity", stage="healed")[0].update(reconnects=1),
                     "lost client")

    def test_restarts_excluded(self):
        self.corrupt("processes", lambda r: where(r, action="stop")[0].update(pid=-1), "process continuity")

    def test_refusal_needs_wire_evidence(self):
        self.corrupt("steps", lambda r: where(r, step="observe", stage="stable")[0].update(code=0),
                     "wrong API refusal")

    def test_no_extra_queries(self):
        self.corrupt("steps", lambda r: where(r, step="observe", stage="later")[0].update(sent=2),
                     "wrong call count")

    def test_no_unconfirmed_advance(self):
        self.corrupt("steps", lambda r: r.remove(only(r, step="ack_sync")), "expected one record")

    def test_stale_view_after_heal(self):
        self.corrupt("steps", lambda r: where(r, step="observe", stage="healed", method="consumer")[0]
                     .update(position=[0, 0, 0, 0, 0, 5]), "wrong SDK position")

    def test_commit_bound_to_original_image(self):
        self.corrupt("images", lambda r: r[0]["committed"].update(index=0), "commit mismatch")


if __name__ == "__main__":
    BASE = Path(sys.argv[1])
    unittest.main(argv=[sys.argv[0]], verbosity=2)
