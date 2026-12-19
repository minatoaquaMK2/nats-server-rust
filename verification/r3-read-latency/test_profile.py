# SPDX-License-Identifier: Apache-2.0
"""Synthetic operation timelines. No process, wall-clock or network dependencies."""

from dataclasses import replace
from unittest import TestCase, main

from crossover import paired, schedule, summarize
from profile_report import Span, analyze, bpf_records, decode, summary
from test_timings import RPC, marks
from timings import rpc_breakdown


class Attribution(TestCase):
    def setUp(self):
        # Both peers independently used RPC 9. Requests in opposite directions
        # must keep their own serial and timing, including on worker migration.
        self.rpc = [(*r[:4], r[4] * 100) for r in RPC]
        self.costs = [Span("B", 2, 100, 1, 3000, 3000), Span("C", 3, 100, 2, 1400, 8000)]
        self.frames = []
        self.stages = []
        for node, pid in (("B", 2), ("C", 3)):
            lines = []
            for i, (at, src, serial, side) in enumerate(
                [
                    (1600, "C", 50, "request"),
                    (3300, "B", 61, "request"),
                    (4600, "C", 51, "response"),
                    (8700, "B", 62, "response"),
                ]
            ):
                t = i * 2 + 1
                stage, delta = (3, 10) if src == node else (5, 70)
                self.stages.append(("seal" if stage == 3 else "open", node, at + delta - 5, 40))
                lines += [
                    f"R3COST {pid} {t} {stage} {at + delta} 5",
                    f"R3COST {pid} {t + 1} {stage + 1} {at + delta + 10} 20",
                    f"R3LINK {pid} {t} {t + 1} {serial} {side} 9 283",
                ]
            spans, packets = decode(node, pid, lines)
            self.costs.extend(spans)
            self.frames.extend(packets)
        self.bpf = {(c.pid, c.ticket, c.stage): c.ns + 1 for c in self.costs}

    def measure(self, node="C", use_bpf=True):
        call = dict(
            api="StreamInfo",
            ns=10000,
            parts_ns={"quorum": 3010},
            rpc=rpc_breakdown(self.rpc, 1000, 10000, False, node, "B"),
        )
        return analyze(
            call,
            (1000, 10000),
            node,
            "B",
            self.costs,
            self.frames,
            self.rpc,
            self.bpf if use_bpf else None,
            self.stages,
        )

    def test_no_double_counting_or_ambiguous_transport_span(self):
        first = self.measure()["rpc"][0]["request"]
        self.assertEqual(
            first["elapsed_ns"], dict(before_seal=5, seal=40, transit=20, open=40, after_open=295)
        )
        self.stages.append(self.stages[0])
        with self.assertRaises(ValueError):
            self.measure()
        self.stages.pop()
        self.stages.pop()
        with self.assertRaises(ValueError):
            self.measure()

    def test_disjoint_elapsed_time_and_nested_work(self):
        call = self.measure()
        self.assertEqual((call["read_index"]["ns"], call["forward"]["ns"]), (3000, 8000))
        self.assertEqual(call["forward_outside_handler_ns"], 8000 - (8600 - 2200))
        self.assertEqual(call["other_ns"], 5400)
        self.assertEqual([r["request"]["serial"] for r in call["rpc"]], [50, 61])
        out = summary([call] * 3, 30111)
        self.assertEqual(
            out["elapsed_ns"],
            dict(read_index=9000, forward_excluding_handler=4800, sdk_and_remaining_work=16311),
        )
        self.assertEqual(out["frames"], 12)
        self.assertEqual(out["nested_ns"], dict(sign=240, verify=240, digest_rx=60, digest_tx=60))
        self.assertEqual(out["nested_bpf_ns"]["verify"], 252)
        with self.assertRaises(ValueError):
            summary([call] * 3, 29999)

    def test_direct_has_no_forward_and_needs_no_observer(self):
        self.costs.pop(1)
        self.rpc = self.rpc[7:]
        call = self.measure("B", False)
        self.assertNotIn("forward", call)
        self.assertEqual(call["forward_outside_handler_ns"], 0)
        self.assertEqual(call["verify_ns"], 40)
        self.assertNotIn("nested_bpf_ns", summary([call] * 3, 30000))

    def test_extra_or_missing_frame(self):
        self.frames.append(self.frames[0])
        with self.assertRaises(ValueError):
            self.measure()
        self.frames.pop()
        self.frames.pop()
        with self.assertRaises(ValueError):
            self.measure()

    def test_mismatched_wire_identity_or_time(self):
        original = self.frames[0]
        for edit in (
            dict(size=20),
            dict(serial=60),
            dict(side="response"),
            dict(rpc=7),
            dict(signature=replace(original.signature, start=1620)),
            dict(digest=replace(original.digest, node="C")),
        ):
            self.frames[0] = replace(original, **edit)
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                self.measure()

    def test_missing_or_wrong_pid_observer_records(self):
        for key in list(self.bpf):
            elapsed = self.bpf.pop(key)
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.measure()
            self.bpf[key] = elapsed - 2
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.measure()
            self.bpf[key] = elapsed

    def test_invalid_scope_or_second_barrier(self):
        original = self.costs[0]
        for edit in (dict(start=1950), dict(ns=3300), dict(node="C"), dict(stage=2)):
            self.costs[0] = replace(original, **edit)
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                self.measure()
        self.costs[0] = original
        self.costs.append(replace(original, ticket=300))
        with self.assertRaises(ValueError):
            self.measure()

    def test_background_heartbeat_is_excluded_or_ambiguous(self):
        self.rpc += marks("heartbeat", 10, "B", "C", range(9500, 10200, 100))
        self.assertEqual(len(self.measure()["rpc"]), 2)
        self.rpc += marks("heartbeat", 11, "B", "C", range(5000, 5700, 100))
        with self.assertRaises(ValueError):
            self.measure()

    def test_cost_ticket_uniqueness_stage_order_and_pid(self):
        clean = ["R3COST 2 1 3 100 5", "R3COST 2 2 4 106 20", "R3LINK 2 1 2 6 request 2 500"]
        for variant in (
            clean + clean[:1],
            clean + clean[-1:],
            clean[1:],
            [clean[0], "R3COST 2 2 4 101 10", clean[2]],
            [clean[0], "R3COST 2 2 6 106 20", clean[2]],
            [clean[0], "R3COST 3 2 4 106 20", clean[2]],
        ):
            with self.subTest(variant=variant), self.assertRaises(ValueError):
                decode("B", 2, variant)

    def test_lost_truncated_or_repeated_ebpf(self):
        begin, event, end = "R3BPF READY", "R3BPF 2 400 5 560", "R3BPF DONE"
        self.assertEqual(bpf_records([begin, event, end]), {(2, 400, 5): 560})
        for rows in (
            [begin, event],
            [begin, end],
            [event, begin, end],
            [begin, event, end, event],
            [begin, event, event, end],
            [begin, event, "R3BPF 2 400 6 770", end],
            [begin, "R3BPF ORPHAN 2 400 6", end],
            [begin, event, "Lost 1 events", end],
        ):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                bpf_records(rows)


class Crossover(TestCase):
    @staticmethod
    def samples():
        return [
            dict(
                pair=n,
                pick=pick,
                name=name,
                timing=dict(
                    retained="B" if pick == 0 else "C",
                    leader="B",
                    release_to_sdk_ns=100 * n + (1 if name == "base" else 0),
                ),
            )
            for n, pick, order in schedule(1)
            for name in order
        ]

    def test_order_balance_and_signed_difference(self):
        groups = paired(self.samples(), 1)
        self.assertEqual([i["first"] for i in groups["direct"]], ["base", "candidate"])
        self.assertEqual([i["first"] for i in groups["forwarded"]], ["candidate", "base"])
        result = summarize(groups["direct"])
        self.assertEqual((result["faster"], result["delta_median_ns"]), (2, -1))

    def test_no_truncation_reordering_or_role_substitution(self):
        rows = self.samples()
        for variant in (rows[:-1], rows + [rows[0]], rows[::-1], rows[:1] + rows):
            with self.assertRaises(ValueError):
                paired(variant, 1)
        rows[0]["timing"]["retained"] = "C"
        with self.assertRaises(ValueError):
            paired(rows, 1)
        rows[1]["timing"]["retained"] = "C"
        with self.assertRaises(ValueError):
            paired(rows, 1)


if __name__ == "__main__":
    main()
