-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Expected
import Anneal.MirWp

namespace Proof

open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

theorem execution (enabled progress : Bool) :
    execProg (entryProgForBody Captured.program 0) 64
      (Spec.query enabled progress)
      (fun outcome => outcome = Spec.expected enabled progress) := by
  cases enabled <;> cases progress <;> rfl

theorem totalCorrectness : Spec.respectsRetry Captured.program := by
  intro enabled progress
  have ⟨post, terminates, out, returned, result⟩ :=
    wellFormed_and_spec_of_wp (entryProgForBody Captured.program 0)
      (Spec.query enabled progress) 64
      (fun outcome => outcome = Spec.expected enabled progress)
      (wpProg_of_execProg (execution enabled progress))
  exact ⟨post, terminates, result ▸ returned⟩

private theorem inputShape (args : List Val)
    (valid : ValidEntryArgs Captured.body_0 args) :
    ∃ a b : Bool, args = (Spec.query a b).args := by
  change checkArgsMatch args [.bool, .bool] = true at valid
  let ⟨va, ra, ha, ta, oka⟩ := checkArgsMatch_cons_iff.mp valid
  let ⟨vb, rb, hb, tb, okb⟩ := checkArgsMatch_cons_iff.mp oka
  let ⟨a, ea⟩ := checkVal_bool_iff.mp ta
  let ⟨b, eb⟩ := checkVal_bool_iff.mp tb
  exact ⟨a, b, by
    rw [ha, hb, ea, eb, checkArgsMatch_nil_iff.mp okb] <;> rfl⟩

public theorem verify : Expected.claim := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, ?_, totalCorrectness⟩
  intro id body found
  cases id with
  | zero =>
      have same : Captured.program.bodies[0] = body := Option.some.inj found
      subst body
      refine ⟨found, rfl, ?_⟩
      intro args valid _
      have ⟨a, b, h⟩ := inputShape args valid
      rw [h]
      exact (totalCorrectness a b).1.1
  | succ id => cases found

end Proof
