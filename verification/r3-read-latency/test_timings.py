#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Logical controls for the stopwatch and its attribution. No broker, network or sleeps."""
from copy import deepcopy
from unittest import TestCase, main
from unittest.mock import patch

from timings import observation, partition, rpc_breakdown, stamp, union

# Synthetic ns. One forwarded request after the old leader exits.
ROWS = [("submit", "C", 12, 90), ("admission", "C", 13, 2), ("leader", "B", 25, 60),
        ("quorum", "B", 30, 30), ("image", "B", 63, 4), ("applied", "B", 71, 8),
        ("peer", "B", 72, 2), ("peer", "B", 72, 3), ("piggyback", "B", 73, 1)]
EVENTS = ("start", "request", "dispatch", "service", "handled", "reply", "done")


def marks(kind, serial, sender, receiver, ticks):
    return [(kind, serial, e, sender if e in ("start", "request", "done") else receiver, t)
            for e, t in zip(EVENTS, ticks)]


RPC = (marks("read", 9, "C", "B", (15, 16, 20, 22, 86, 87, 92)) +
       marks("heartbeat", 9, "B", "C", (31, 33, 37, 38, 44, 46, 51)))


class Attribution(TestCase):
    def test_regular(self):
        result = partition(ROWS, 10, 100, False, "C", "B")
        self.assertEqual(result["parts_ns"], dict(sdk_and_broker=10, admission=2, quorum=30,
                         routing=28, leader_other=18, image=4, write=0, applied=8))

    def test_storage_stays_nested(self):
        self.assertEqual(union([(2, 30), (1, 10), (17, 26), (40, 49)]), 38)
        rows = [("submit", "C", 11, 96), ("admission", "C", 12, 1),
                ("quorum", "C", 14, 5), ("leader", "B", 21, 78),
                ("write", "B", 25, 50), ("applied", "B", 75, 20),
                ("peer", "B", 76, 3), ("peer", "B", 76, 18), ("follower", "C", 79, 10)]
        for who, delta in [("B", 0), ("C", 10)]:
            for name, at in [("append", 25), ("save_committed", 51)]:
                rows.extend([(name, who, at+delta, 24), ("persist", who, at+delta, 22)])
        p = partition(rows, 10, 100, True, "C", "B")
        self.assertEqual(p["nested_ns"]["persist_union"], 58)
        self.assertEqual(p["nested_ns"]["persist_in_write"], 50)
        self.assertEqual(sum(p["parts_ns"].values()), 100)
        self.assertEqual(sum(p["overlapping_persists_ns"]), 88)

    def test_path_mismatch(self):
        for rows in (ROWS[1:], ROWS + ROWS[:1], ROWS + [("write", "B", 75, 1)],
                     ROWS + [("persist", "C", 40, 8)], ROWS[:-1],
                     ROWS[:3] + [("quorum", "C", 40, 8)] + ROWS[4:]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                partition(rows, 10, 100, False, "C", "B")

    def test_rpc_legs_and_nested_handler(self):
        fwd, inner = rpc_breakdown(RPC, 10, 100, False, "C", "B")
        self.assertEqual(fwd["parts_ns"], dict(prepare=1, outbound=4, queue=2, handler=64,
                                                encode_reply=1, inbound=5))
        self.assertEqual(inner["ns"], 20)
        self.assertEqual(fwd["ns"], 77)

    def test_rpc_controls(self):
        for rows in (RPC[:-1], RPC[1:], RPC + RPC[:1], RPC[7:],
                     RPC + marks("read", 10, "C", "B", range(7, 14)),
                     [(*r[:3], "A", r[4]) if r[2] == "service" else r for r in RPC],
                     [(*r[:4], 105) if r[2] == "dispatch" else r for r in RPC]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                rpc_breakdown(rows, 10, 100, False, "C", "B")

    def test_monitor_is_separate_and_an_ambiguous_preflight_fails(self):
        heartbeat = RPC[7:]
        preflight = marks("confirm", 1, "C", "B", range(11, 18))
        monitor = marks("confirm", 2, "C", "B", range(64, 71))
        logged = preflight + heartbeat + marks("forward", 3, "C", "B", range(22, 29))
        out = rpc_breakdown(logged + monitor, 10, 100, True, "C", "B", (11, 20))
        self.assertIn("outside_preflight", out[-1])
        self.assertEqual(out[0]["ns"], 6)
        for marks_ in (logged + marks("confirm", 4, "C", "B", range(14, 21)),
                       logged + marks("confirm", 5, "C", "B", range(15, 22)),
                       logged[7:] + monitor):
            with self.assertRaises(ValueError):
                rpc_breakdown(marks_, 10, 100, True, "C", "B", (11, 20))

    def test_utc(self):
        self.assertEqual(stamp("1970-01-01T00:00:01.02Z"), 1_020_000_000)
        self.assertEqual(stamp("1970-01-01T00:00:01Z"), 1_000_000_000)
        for when in ("1970-01-01T00:00:01", "1970-01-01T00:00:01.0000000001Z"):
            with self.assertRaises(ValueError):
                stamp(when)


class Observer(TestCase):
    def setUp(self):
        self.info = dict(transient_reads=[], converging={}, summary=dict(new="B", retained="C"),
                         elapsed_ms=dict(exit_to_observation=3.0))
        self.proc = [dict(event=e, clock=t, utc_ns=t, **kwargs) for e, t, kwargs in (
            ("exit", 0, dict(reason="leader")), ("socket", 500_000, dict(stage="stopped")),
            ("release", 1_000_000, dict(stage="before")), ("socket", 2_900_000, dict(stage="elected")),
            ("observe", 3_000_000, dict(stage="elected")))]
        self.session = [dict(event="barrier", stage="elected", at="1970-01-01T00:00:00.0025Z")]

    def evaluate(self, info=None, proc=None, session=None, rows=(), rpc=()):
        from pathlib import Path
        with patch("timings.trace", side_effect=[proc or self.proc, session or self.session]), \
             patch("timings.spans", return_value=iter(rows)), patch("timings.rpc_marks", return_value=iter(rpc)):
            return observation(Path("dummy"), info or self.info, True, "release")

    def test_original_interval(self):
        result = self.evaluate()
        self.assertEqual(result["release_to_sdk_ns"], 1_500_000)
        self.assertEqual(result["before_release_ns"] + result["sdk_to_observer_ns"], 1_500_000)
        self.assertEqual(result["total_ns"], 3_000_000)

    def test_no_resampling_or_mixed_scores(self):
        proc = deepcopy(self.proc)
        proc[1]["proc"] = dict(rows=2)
        skew = deepcopy(self.proc)
        skew[1]["clock"] += 200_000
        for changes in [dict(info=dict(self.info, transient_reads=["503"])),
                        dict(info=dict(self.info, converging={"elected": 1})),
                        dict(session=self.session*2), dict(session=[dict(self.session[0], timing_ns=[])]),
                        dict(proc=proc), dict(proc=skew), dict(rows=ROWS), dict(rpc=RPC)]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.evaluate(**changes)

    def test_record_the_rejection_before_exiting_nonzero(self):
        from contextlib import redirect_stderr, redirect_stdout
        from io import StringIO
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        import timings

        first = self.evaluate()
        go = dict(self.info, transient_reads=[dict(api="StreamInfo", error="deadline")])
        scores = dict(binaries={}, pairs=[dict(go=go, rust=self.info)])
        with TemporaryDirectory() as d:
            output = Path(d) / "one.json"
            argv = ["timings.py", d, "--mode", "release", "--rounds", "1", "--save", str(output)]
            with patch("sys.argv", argv), patch("timings.score", return_value=scores), \
                 patch("timings.audit"), redirect_stdout(StringIO()), redirect_stderr(StringIO()), \
                 patch("timings.observation", side_effect=[ValueError("no first sample"), first]), \
                 self.assertRaises(SystemExit) as caught:
                timings.main()
            self.assertEqual(caught.exception.code, 1)
            data = json.loads(output.read_text())
            self.assertEqual(data["pairs"], [dict(rust=first, go=None)])
            self.assertEqual(data["rejected"][0]["errors"], go["transient_reads"])


if __name__ == "__main__":
    main()
