-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Expected
import Anneal.MirWp

namespace Proof

open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

theorem execution (present tail star equal : Bool) :
    execProg (entryProgForBody Captured.program 0) 64
      (Spec.query present tail star equal)
      (fun outcome => outcome = Spec.expected present tail star equal) := by
  cases present <;> cases tail <;> cases star <;> cases equal <;> rfl

theorem totalCorrectness : Spec.respectsTokenDecision Captured.program := by
  intro present tail star equal
  have ⟨post, terminates, out, returned, result⟩ :=
    wellFormed_and_spec_of_wp (entryProgForBody Captured.program 0)
      (Spec.query present tail star equal) 64
      (fun outcome => outcome = Spec.expected present tail star equal)
      (wpProg_of_execProg (execution present tail star equal))
  exact ⟨post, terminates, result ▸ returned⟩

private theorem inputShape (args : List Val)
    (valid : ValidEntryArgs Captured.body_0 args) :
    ∃ a b c d : Bool, args = (Spec.query a b c d).args := by
  change checkArgsMatch args [.bool, .bool, .bool, .bool] = true at valid
  let ⟨va, ra, ha, ta, oka⟩ := checkArgsMatch_cons_iff.mp valid
  let ⟨vb, rb, hb, tb, okb⟩ := checkArgsMatch_cons_iff.mp oka
  let ⟨vc, rc, hc, tc, okc⟩ := checkArgsMatch_cons_iff.mp okb
  let ⟨vd, rd, hd, td, okd⟩ := checkArgsMatch_cons_iff.mp okc
  let ⟨a, ea⟩ := checkVal_bool_iff.mp ta
  let ⟨b, eb⟩ := checkVal_bool_iff.mp tb
  let ⟨c, ec⟩ := checkVal_bool_iff.mp tc
  let ⟨d, ed⟩ := checkVal_bool_iff.mp td
  exact ⟨a, b, c, d, by
    rw [ha, hb, hc, hd, ea, eb, ec, ed, checkArgsMatch_nil_iff.mp okd] <;> rfl⟩

public theorem verify : Expected.claim := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, ?_, totalCorrectness⟩
  intro id body found
  cases id with
  | zero =>
      have same : Captured.program.bodies[0] = body := Option.some.inj found
      subst body
      refine ⟨found, rfl, ?_⟩
      intro args valid _
      have ⟨a, b, c, d, h⟩ := inputShape args valid
      rw [h]
      exact (totalCorrectness a b c d).1.1
  | succ id => cases found

end Proof
