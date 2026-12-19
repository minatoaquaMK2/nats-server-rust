#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The offline reader must preserve the rejected side and the original trace."""

import contextlib
import io
import tempfile
import unittest
from pathlib import Path

from incomplete import main, observer, require_go_errors, same_json


def timing():
    return dict(
        mode="read-index",
        legacy_probes=False,
        pairs=[{"rust": {"x": 1}, "go": {"x": 2}}, {"rust": {"x": 3}, "go": None}],
        rejected=[dict(pair=2, side="go", reason="not a first observation", errors=[{"api": "StreamInfo"}])],
    )


class Refusals(unittest.TestCase):
    def test_one_missed_go_view_with_all_rust_observations(self):
        recorded = timing()
        require_go_errors(recorded, 2)
        self.assertEqual(recorded, timing())

    def test_release_and_legacy_traces_stay_out(self):
        for field, value in [("mode", "release"), ("legacy_probes", True)]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                require_go_errors(dict(timing(), **{field: value}), 2)

    def test_unusable_rust_read_stops_the_report(self):
        record = timing()
        record["pairs"][0]["rust"] = None
        with self.assertRaises(ValueError):
            require_go_errors(record, 2)

    def test_replacement_or_missing_pairs_are_not_recoverable(self):
        record = timing()
        with self.assertRaises(ValueError):
            require_go_errors(record, 1)
        record["pairs"][1]["go"] = {"x": 4}
        with self.assertRaises(ValueError):
            require_go_errors(record, 2)

    def test_original_rejection_must_match(self):
        for key, value in [("side", "rust"), ("pair", 1), ("reason", "clock skew"), ("errors", [])]:
            record = timing()
            record["rejected"][0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                require_go_errors(record, 2)

    def test_clean_or_duplicate_rejections_stay_out(self):
        record = timing()
        for n in (0, 2):
            with self.subTest(n=n), self.assertRaises(ValueError):
                require_go_errors(dict(record, rejected=record["rejected"] * n), 2)

    def test_partial_background_rpc_has_the_same_json_identity(self):
        mem = {"rpc": [{"partial": {"start": ("B", 847)}}]}
        saved = {"rpc": [{"partial": {"start": ["B", 847]}}]}
        self.assertTrue(same_json(mem, saved))
        for replacement in [["A", 847], ["B", 846], ["B"], ["B", 847.0]]:
            saved["rpc"][0]["partial"]["start"] = replacement
            self.assertFalse(same_json(mem, saved))
        self.assertFalse(same_json({"x": 1}, {"x": True}))

    def test_observer_must_be_complete_if_present(self):
        self.assertEqual(observer(None, None, None), (None, None))
        with tempfile.TemporaryDirectory() as d:
            f, err, rc = [Path(d) / n for n in ("events", "errors", "exit")]
            f.write_text("R3BPF READY\nR3BPF 5 55 1 300\nR3BPF DONE\n")
            err.write_text("")
            rc.write_text("0\n")
            self.assertEqual(observer(f, err, rc)[0], {(5, 55, 1): 300})
            for args in [(None, err, rc), (f, None, rc), (f, err, None)]:
                with self.assertRaises(ValueError):
                    observer(*args)
            for message, status in [("lost events", "0"), ("", "1")]:
                err.write_text(message)
                rc.write_text(status)
                with self.assertRaises(ValueError):
                    observer(f, err, rc)

    def test_bad_input_has_separate_status_and_no_artifact(self):
        with tempfile.TemporaryDirectory() as d:
            root, dst = Path(d) / "run", Path(d) / "report.json"
            root.mkdir()
            (root / "pairs").write_text("2")
            (root / "exit").write_text("0")
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                main([str(root), "--save", str(dst)])
            self.assertEqual(error.exception.code, 2)
            self.assertFalse(dst.exists())

    def test_original_directory_is_read_only(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            receipt = root / "timing.json"
            receipt.write_text("preserved")
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                main([str(root), "--save", str(receipt)])
            self.assertEqual(error.exception.code, 2)
            self.assertEqual(receipt.read_text(), "preserved")


if __name__ == "__main__":
    unittest.main()
