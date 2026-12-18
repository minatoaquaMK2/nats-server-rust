# SPDX-License-Identifier: Apache-2.0
"""Policy tests. Never boot a broker or use a stored acceptance report."""
import unittest
import check

RUST="a"*64


def report(rows):
    return {"schema":2, "mode":"differential", "reference":f"v{check.VERSION}",
            "commit":check.COMMIT, "tag_object":check.TAG_OBJECT,
            "oracle_sha256":check.ORACLE_SHA, "rust_sha256":RUST,
            "harness_sha256":check.parity.harness_digest(),
            "counts":dict(check.Counter(r["verdict"] for r in rows.values())), "cases":rows}


def match():
    return {"verdict":"MATCH","reference":{"observed":{"result":1}},
            "candidate":{"observed":{"result":1}}}


class DifferentialPolicy(unittest.TestCase):
    def score(self, name, row, rc, baseline=True, expected=None):
        return check.score_differential(report({name:row}),expected or (name,),RUST,rc,baseline=baseline)[name]["status"]

    def test_only_matching_reason_is_expected(self):
        name="interop.reads_go_store"
        row={"verdict":"CANDIDATE_ERROR", "reference":{"observed":{"result":1}},
             "candidate":{"error":"RuntimeError: exited normally\nserver log: "+check.REFUSAL}}
        self.assertEqual(self.score(name,row,1),"EXPECTED_GAP")
        self.assertEqual(self.score(name,row,1,False),"FAIL")
        row["candidate"]["error"]="TimeoutError: deadline"
        self.assertEqual(self.score(name,row,1),"FAIL")

    def test_improvement_requires_review(self):
        self.assertEqual(self.score("interop.reads_go_store",match(),0),"FAIL")

    def test_standard_failover_requires_a_match(self):
        name="replicas.failover"
        self.assertEqual(self.score(name,match(),0),"PASS")
        old="routes require headers and do not yet support clustered JetStream"
        row={"verdict":"CANDIDATE_ERROR", "reference":{"observed":{"result":1}},
             "candidate":{"error":"RuntimeError: exited\nserver log: nats-server: "+old}}
        self.assertEqual(self.score(name,row,1),"FAIL")

    def test_new_candidate_difference_is_failure(self):
        row=match()
        row["verdict"]="DIFFERENT"
        row["candidate"]["observed"]["result"]=2
        self.assertEqual(self.score("js.publish_read",row,1),"FAIL")

    def test_oracle_failure_is_not_known_gap(self):
        row={"verdict":"ORACLE_ERROR","reference":{"error":"synthetic oracle failure"}}
        self.assertEqual(self.score("interop.reads_go_durable",row,2),"ERROR")

    def test_missing_evidence_or_exit_mismatch_is_invalid(self):
        with self.assertRaises(ValueError):
            self.score("core.greeting",match(),0,expected=("core.greeting","core.echo_off"))
        with self.assertRaises(ValueError):
            self.score("core.greeting",match(),1)
        row=match()
        row["candidate"].pop("observed")
        with self.assertRaises(ValueError):
            self.score("core.greeting",row,0)

    def test_binding_and_raw_count_are_enforced(self):
        data=report({"core.greeting":match()})
        data["rust_sha256"]="b"*64
        with self.assertRaises(ValueError):
            check.score_differential(data,("core.greeting",),RUST,0)
        data["rust_sha256"]=RUST
        data["counts"]={"MATCH":2}
        with self.assertRaises(ValueError):
            check.score_differential(data,("core.greeting",),RUST,0)


class FixturePolicy(unittest.TestCase):
    def rows(self, payload):
        return check.score_rows(payload,("probe",),2,0,kind="client-pair",
                                rust_sha=RUST,needs_go=True)

    def test_missing_round_or_client_observation_does_not_pass(self):
        one={"round":1,"case":"probe","status":"MATCH","go":{"ok":True},"rust":{"ok":True}}
        envelope={"rust_sha256":RUST,"go_sha256":check.ORACLE_SHA,"nats_py":check.CLIENT,
                  "rows":[one.copy(),dict(one,round=2)]}
        self.assertEqual(len(self.rows(envelope)),2)
        envelope["rows"].pop()
        with self.assertRaises(ValueError):
            self.rows(envelope)
        envelope["rows"].append(dict(one,round=2,rust={}))
        with self.assertRaises(ValueError):
            self.rows(envelope)

    def test_exit_separates_gap_diff_and_broken_input(self):
        self.assertEqual(check.combine([{"status":"EXPECTED_GAP"},{"status":"SKIPPED"}]),0)
        self.assertEqual(check.combine([{"status":"FAIL"},{"status":"EXPECTED_GAP"}]),1)
        self.assertEqual(check.combine([{"status":"FAIL"},{"status":"ERROR"}]),2)
