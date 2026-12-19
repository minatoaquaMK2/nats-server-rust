#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Rescore the original evidence. Negative controls change only in-memory copies."""
import contextlib
import io
import json
from pathlib import Path
import sys
import unittest

from diagnose import inspect, read_trace, PLAN, WIDTH
from score import check_info, one, score, score_trial, select


def read(p):
    return json.loads(p.read_text())


def fixture(case):
    return [json.loads(line) for line in (LIVE / ("1-" + case) / "events.jsonl").read_text().splitlines()]


class Live(unittest.TestCase):
    def test_replay(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(score(LIVE), read(LIVE / "scores.json"))

    def test_minority_success_fails(self):
        rows = fixture("rust-stream")
        x = select(rows, "sdk", stage="alone", method="stream")[0]
        x.pop("error")
        x.pop("api")
        x["info"] = one(rows, "sdk", node=x["node"], method="stream", stage="before")["info"]
        with self.assertRaisesRegex(ValueError, "minority success"):
            score_trial(rows, False, "stream")

    def test_timeout_is_not_an_explicit_refusal(self):
        rows = fixture("rust-consumer")
        x = select(rows, "sdk", stage="alone", method="consumer")[0]
        x.pop("api")
        x["error"] = "context deadline exceeded"
        with self.assertRaisesRegex(ValueError, "explicitly"):
            score_trial(rows, False, "consumer")

    def test_minority_burst(self):
        rows = fixture("rust-stream")
        group = one(rows, "sdk", method="burst")["info"]
        group[0].pop("error")
        group[0].pop("api")
        group[0]["info"] = one(rows, "sdk", stage="observe", method="stream")["info"]
        with self.assertRaisesRegex(ValueError, "minority group success"):
            score_trial(rows, False, "stream")
        rows = fixture("go-stream")
        one(rows, "raftz", stage="end")["start"] = one(rows, "begin")["clock"]
        with self.assertRaisesRegex(ValueError, "post-demotion burst"):
            score_trial(rows, True, "stream")

    def test_both_sequence_axes(self):
        rows = fixture("rust-resume")
        one(rows, "sdk", method="advance")["info"]["confirmed"].pop("consumer_seq")
        with self.assertRaisesRegex(ValueError, "AckSync"):
            score_trial(rows, False, "resume")

    def test_snapshot_and_socket(self):
        for field, reason in [("sent", "requests"), ("socket", "connection"), ("start", "pause interval")]:
            with self.subTest(field=field):
                rows = fixture("rust-stream")
                x = select(rows, "sdk", stage="alone", method="stream")[0]
                x[field] = "other" if field == "socket" else (2 if field == "sent" else 0)
                with self.assertRaisesRegex(ValueError, reason):
                    score_trial(rows, False, "stream")

    def test_go_observations_cannot_move_across_a_probe(self):
        rows = fixture("go-stream")
        select(rows, "raftz", stage="after-pair")[0]["start"] = one(rows, "begin")["clock"]
        with self.assertRaisesRegex(ValueError, "unbracketed"):
            score_trial(rows, True, "stream")

    def test_omitted_demotion_fails(self):
        rows = fixture("go-consumer")
        selected = one(rows, "chosen")["primary"]
        snap = one(rows, "raftz", stage="before", node=selected)["groups"]
        for x in select(rows, "raftz", stage="alone"):
            x["groups"] = snap
        with self.assertRaisesRegex(ValueError, "no demotion"):
            score_trial(rows, True, "consumer")

    def test_rejoin_state(self):
        for case in ("resume", "cold"):
            rows = fixture("rust-" + case)
            leader = one(rows, "chosen")["primary"]
            e = one(rows, "sdk", node=leader, stage="after", method="consumer")
            self.assertTrue(check_info(e, True))
            e["info"]["ack_floor"]["stream_seq"] = 0
            with self.assertRaisesRegex(ValueError, "consumer position"):
                score_trial(rows, False, case)

    def test_cold_needs_a_new_process_and_same_directory(self):
        for key in ("pid", "cwd"):
            rows = fixture("go-cold")
            boots = select(rows, "start", name=one(rows, "chosen")["primary"])
            boots[1][key] = boots[0]["pid"] if key == "pid" else "different"
            with self.assertRaisesRegex(ValueError, "cold lifecycle|restart path"):
                score_trial(rows, True, "cold")


class Diagnostic(unittest.TestCase):
    def test_offline_replay(self):
        for name in ("go", "release", "trace"):
            expected = read(DIAGNOSTIC / "summary.json")[name]
            expected.pop("binary")
            self.assertEqual(inspect(DIAGNOSTIC / name, name == "trace", name == "go"), expected)

    def test_incomplete_and_ambiguous_traces(self):
        leader = read(DIAGNOSTIC / "summary.json")["trace"]["leaders"]["stream"]
        trace = (DIAGNOSTIC / "trace" / f"start-{leader}.log").read_text().splitlines()
        count = len(PLAN) * WIDTH
        end = max(i for i, line in enumerate(trace) if line == "RQ end true")
        i = max(i for i in range(end) if trace[i].startswith("RQ drain "))
        dispatch = next(x for x in trace if x.startswith("RQ dispatch "))
        for broken in [
            trace[:end] + trace[end+1:],
            trace[:i] + [trace[i].replace("true", "false")] + trace[i+1:],
            trace[:i] + [trace[i]] + trace[i:],
            trace + [dispatch],
            trace[:end],
        ]:
            with self.assertRaises(ValueError):
                read_trace(broken, count)


if __name__ == "__main__":
    LIVE, DIAGNOSTIC = [Path(p) for p in sys.argv[1:]]
    unittest.main(argv=[sys.argv[0]], verbosity=2)
