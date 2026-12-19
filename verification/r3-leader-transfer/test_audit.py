# SPDX-License-Identifier: Apache-2.0
"""The stricter scorer must fail even if an eventual observation looks good."""
import unittest

from audit import first_read, proof

LOG = """[42] 2026/12/19 00:00:00.000000 [INF] Initiating Shutdown...
[42] 2026/12/19 00:00:00.200000 [INF] R3 leader transfer completed source=A target=B previous_term=2 term=3 previous_index=7 applied=8
[42] 2026/12/19 00:00:00.220000 [INF] Server Exiting.."""


class Audit(unittest.TestCase):
    def test_first_attempt(self):
        good = dict(summary={"new": "B"}, transient_reads=[], converging={"joined": 1},
                    leaders={"elected": ["B", "B", "B"]})
        first_read(good)
        for change in [
            dict(transient_reads=[{"stage": "elected", "response": {"code": 503}}]),
            dict(transient_reads=[{"stage": "joined", "error": "timeout"}]),
            dict(converging={"elected": 1}),
            dict(leaders={"elected": ["B", "B", "C"]}),
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                first_read({**good, **change})

    def test_queued_or_stale_is_not_a_transfer(self):
        self.assertEqual(proof(LOG, 42, "A", "B")["transfer_ms"], 200)
        for before, after in [
            ("completed", "incomplete"), ("completed", "queued"),
            ("source=A", "source=B"), ("target=B", "target=C"),
            ("term=3", "term=2"), ("applied=8", "applied=7"),
            ("00.200", "00.300"), ("[42]", "[44]"),
            ("00.2", "03.2"), ("00.220", "08.220"),
        ]:
            with self.subTest(change=after), self.assertRaises(ValueError):
                proof(LOG.replace(before, after), 42, "A", "B")
        with self.assertRaises(ValueError):
            proof(LOG + "\n" + LOG, 42, "A", "B")


if __name__ == "__main__":
    unittest.main()
