"""Fast, offline self-tests for the probes and their verdict accounting."""
from __future__ import annotations

import argparse
from contextlib import redirect_stdout, redirect_stderr
import io
import json
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

import fetch_oracle
import inventory
import parity
from wire import Message, Wire, check, publish, same


class LocalTests(unittest.TestCase):
    def test_binary_publish_length_counts_headers_and_bytes(self):
        hdr = b"NATS/1.0\r\n\r\n"
        expected = b"HPUB a b 12 15\r\n" + hdr + b"\x00\r\n\r\n"
        self.assertEqual(publish("a", b"\x00\r\n", "b", hdr), expected)
        self.assertEqual(publish("x"), b"PUB x 0\r\n\r\n")

    def test_message_reader_respects_frame_boundaries_and_controls(self):
        client, server = socket.socketpair()
        with client, server:
            server.sendall(b'INFO {"proto":1}\r\nPING\r\nINFO {"name":"updated"}\r\n'
                           b"HMSG a 1 reply 12 16\r\nNATS/1.0\r\n\r\n\x00\xff\r\n\r\n"
                           b"MSG a 2 0\r\n\r\nPONG\r\n")
            wire = Wire(client)
            self.assertEqual(wire.event(), Message("a", "1", "reply", b"NATS/1.0\r\n\r\n", b"\x00\xff\r\n"))
            self.assertEqual(server.recv(32), b"PONG\r\n")
            self.assertEqual(wire.info["name"], "updated")
            self.assertEqual(wire.event(), Message("a", "2"))
            self.assertEqual(wire.event(), b"PONG")

    def test_eof_is_a_failure_not_an_empty_response(self):
        c, s = socket.socketpair()
        with c, s:
            s.sendall(b"INFO {}\r\n")
            s.shutdown(socket.SHUT_WR)
            with self.assertRaises(EOFError):
                Wire(c).event()

    def test_no_implicit_optimization_skips(self):
        with self.assertRaises(AssertionError):
            check(False, "must fail even under python -O")
        with self.assertRaises(AssertionError):
            same(b"left", b"right")
        self.assertIn("error", parity.observe(type("Missing", (), {"paired": False,
                                                                      "__call__": lambda s, exe: None})(),
                                              "candidate", "oracle"))

    def test_reject_unverified_archive(self):
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            fetch_oracle.binary(b"not an approved release")

    def test_unknown_selector_and_self_comparison(self):
        with tempfile.TemporaryDirectory() as d:
            duplicate = Path(d) / "copy"
            duplicate.write_bytes(b"fixture")
            duplicate.chmod(0o700)
            for opts, message in [
                (["--list", "--suite", "absent"], "unknown selector"),
                (["--rust", str(duplicate), "--go", str(duplicate)], "reference must be the exact"),
            ]:
                err = io.StringIO()
                with patch.object(sys, "argv", ["parity.py", *opts]), redirect_stderr(err):
                    with self.assertRaises(SystemExit) as exc:
                        parity.main()
                    self.assertEqual(exc.exception.code, 2)
                self.assertIn(message, err.getvalue())
            with patch.object(parity, "ORACLE_SHA", parity.digest(duplicate)), \
                    patch.object(sys, "argv", ["parity.py", "--rust", str(duplicate), "--go", str(duplicate)]), \
                    redirect_stderr(io.StringIO()) as err:
                with self.assertRaises(SystemExit) as exc:
                    parity.main()
                self.assertEqual(exc.exception.code, 2)
                self.assertIn("identical to the Go oracle", err.getvalue())

    def test_offline_inventory_has_no_missing_or_double_counted_checks(self):
        d = json.loads((parity.HERE / "inventory.json").read_text())
        names = [v for gate in d["gates"] for v in gate["checks"]]
        self.assertEqual(sorted(names), sorted(parity.CASES))
        self.assertEqual(d["reference"]["commit"], parity.COMMIT)
        self.assertEqual(len(set(d["go_files"])), 258)
        self.assertEqual(d["counts"]["cli_registered_names"], len(d["cli_registrations"]))
        self.assertEqual(d["counts"]["monitor_registered_paths"], len(d["monitor_routes"]))

    def test_partial_or_oracle_only_report_not_release_evidence(self):
        with self.assertRaises(AssertionError):
            inventory.validate({"mode": "oracle-only"})
        partial = dict(mode="differential", commit=parity.COMMIT, oracle_sha256=parity.ORACLE_SHA,
                       rust_sha256="3" * 64, harness_sha256=parity.harness_digest(), cases={})
        with self.assertRaisesRegex(AssertionError, "full run"):
            inventory.validate(partial)

    def test_all_verdicts_and_exit_codes(self):
        with tempfile.TemporaryDirectory() as d:
            reference = Path(d) / "go"
            rust = Path(d) / "native"
            reference.write_bytes(b"reference")
            rust.write_bytes(b"native")
            report = Path(d) / "report.json"
            args = argparse.Namespace(report=report)
            for reference_value, candidate, expected, rc in [
                (42, 42, "MATCH", 0), (42, 41, "DIFFERENT", 1),
                (42, None, "CANDIDATE_ERROR", 1), (None, 42, "ORACLE_ERROR", 2),
                (42, "not-run", "ORACLE_OK", 0),
            ]:
                called = []

                def probe(exe):
                    called.append(exe)
                    return reference_value if exe == reference else candidate

                probe.paired = False
                candidate_bin = None if candidate == "not-run" else rust
                with patch.object(parity, "ORACLE_SHA", parity.digest(reference)), redirect_stdout(io.StringIO()):
                    actual = parity.compare(argparse.ArgumentParser(), args, {"test.one": probe},
                                            reference, candidate_bin)
                evidence = json.loads(report.read_text())
                self.assertEqual(actual, rc)
                self.assertEqual(evidence["counts"], {expected: 1})
                self.assertEqual(evidence["by_suite"], {"test": {expected: 1}})
                self.assertEqual(len(called), 1 if expected in ("ORACLE_ERROR", "ORACLE_OK") else 2)


if __name__ == "__main__":
    unittest.main()
