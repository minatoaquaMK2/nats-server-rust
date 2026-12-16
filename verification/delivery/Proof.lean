-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Expected
import Anneal.MirWp
import Init.Data.Int.Order

namespace Proof

open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

private def dead : LocalSlot := .dead
private def fresh : LocalSlot := .immediate none
private def bit (b : Bool) : LocalSlot := .immediate (some (.bool b))
private noncomputable def num (n : BitVec 64) : LocalSlot := .immediate (some (Spec.u64Arg n))

private noncomputable def control (d m : BitVec 64) (u : Bool) (bb pc : Nat)
    (out : LocalSlot := fresh) (r4 r5 r6 r7 r8 : LocalSlot := dead) : State :=
  mkState bb pc [out, num d, num m, bit u, r4, r5, r6, r7, r8]

private noncomputable def readU64 (x : BitVec 64) : Int :=
  decodeScalar ⟨.i64, false, bvZeroExtend 128 x⟩

private noncomputable def limitZero (m : BitVec 64) : Bool :=
  readU64 m == decodeScalar ⟨.i64, false, BitVec.ofNat 128 0⟩

private noncomputable def below (d m : BitVec 64) : Bool :=
  decide (readU64 d < readU64 m)

private theorem readU64_eq (x : BitVec 64) : readU64 x = Int.ofNat x.toNat := by
  have inRange : (bvZeroExtend 128 x).toNat < intWidthModulus .i64 := by
    rw [bvZeroExtend_128_toNat]
    exact x.isLt
  unfold readU64
  rw [decodeScalar_unsigned_of_lt inRange, bvZeroExtend_128_toNat]

private theorem limitZero_eq (m : BitVec 64) : limitZero m = (m.toNat == 0) := by
  unfold limitZero
  rw [readU64_eq]
  change (Int.ofNat m.toNat == Int.ofNat 0) = (m.toNat == 0)
  cases z : m.toNat == 0 with
  | false => exact beq_false_of_ne (fun q => ne_of_beq_false z (Int.ofNat.inj q))
  | true =>
    rw [eq_of_beq z]
    exact beq_self_eq_true _

private theorem below_eq (d m : BitVec 64) :
    below d m = decide (d.toNat < m.toNat) := by
  unfold below
  rw [readU64_eq, readU64_eq]
  have comparisonIff :
      Int.ofNat d.toNat < Int.ofNat m.toNat ↔ d.toNat < m.toNat := Int.ofNat_lt
  cases h : decide (d.toNat < m.toNat) with
  | false =>
    apply decide_eq_false
    intro comparison
    have contradiction : decide (d.toNat < m.toNat) = true :=
      decide_eq_true (comparisonIff.mp comparison)
    rw [h] at contradiction
    cases contradiction
  | true => exact decide_eq_true (comparisonIff.mpr (of_decide_eq_true h))

private theorem expectedIfZero (d m : BitVec 64) (u : Bool) (h : limitZero m = true) :
    Spec.shouldKeep d m u = !u := by
  have hm : m.toNat = 0 := eq_of_beq ((limitZero_eq m).symm.trans h)
  cases u <;> simp [Spec.shouldKeep, hm]

private theorem expectedIfPositive (d m : BitVec 64) (u : Bool) (h : limitZero m = false) :
    Spec.shouldKeep d m u = below d m := by
  have hm : m.toNat ≠ 0 := by
    intro hzero
    rw [limitZero_eq, hzero] at h
    cases h
  rw [below_eq]
  simp [Spec.shouldKeep, hm]

private theorem withValidArgs (d m : BitVec 64) (u : Bool) :
    ValidEntryArgs Captured.body_0 (Spec.query d m u).args := by
  change checkArgsMatch [Spec.u64Arg d, Spec.u64Arg m, .bool u]
    [.int .i64 false, .int .i64 false, .bool] = true
  exact checkArgsMatch_cons_iff.mpr
    ⟨_, _, rfl, checkVal_u64_bvZeroExtend d, checkArgsMatch_cons_iff.mpr
      ⟨_, _, rfl, checkVal_u64_bvZeroExtend m, checkArgsMatch_cons_iff.mpr
        ⟨_, _, rfl, rfl, rfl⟩⟩⟩

/-- Every valid MIR representation of a u64 has a corresponding BitVec 64. -/
private theorem encodingComplete {x : BitVec 128}
    (h : truncateBits .i64 x = x) :
    bvZeroExtend 128 (BitVec.ofNat 64 x.toNat) = x := by
  apply bitVec_eq_of_toNat_eq
  calc
    (bvZeroExtend 128 (BitVec.ofNat 64 x.toNat)).toNat
        = (BitVec.ofNat 64 x.toNat).toNat := bvZeroExtend_128_toNat _
    _ = (truncateBits .i64 x).toNat := (toNat_truncateBits .i64 x).symm
    _ = x.toNat := congrArg BitVec.toNat h

private theorem inputShape (args : List Val)
    (valid : ValidEntryArgs Captured.body_0 args) :
    ∃ (d m : BitVec 64) (u : Bool), args = (Spec.query d m u).args := by
  change checkArgsMatch args [.int .i64 false, .int .i64 false, .bool] = true at valid
  let ⟨a, ar, ha, va, oka⟩ := checkArgsMatch_cons_iff.mp valid
  let ⟨b, br, hb, vb, okb⟩ := checkArgsMatch_cons_iff.mp oka
  let ⟨c, cr, hc, vc, okc⟩ := checkArgsMatch_cons_iff.mp okb
  let ⟨d, ed, dt⟩ := checkVal_int_iff.mp va
  let ⟨m, em, mt⟩ := checkVal_int_iff.mp vb
  let ⟨u, eu⟩ := checkVal_bool_iff.mp vc
  refine ⟨BitVec.ofNat 64 d.toNat, BitVec.ofNat 64 m.toNat, u, ?_⟩
  rw [ha, hb, hc, ed, em, eu, checkArgsMatch_nil_iff.mp okc]
  simp only [Spec.query, Spec.u64Arg, encodingComplete dt, encodingComplete mt]

/-- Execute the common comparison against zero. -/
private theorem prefixTrace (d m : BitVec 64) (u : Bool) :
    Reach Captured.body_0 (control d m u 0 0)
      (control d m u 0 4 (r4 := bit (limitZero m)) (r5 := fresh)) := by
  have step0 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 0 0) = .step (control d m u 0 1 (r4 := fresh)) :=
    rfl
  have step1 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 0 1 (r4 := fresh)) = .step (control d m u 0 2 (r4 := fresh) (r5 := fresh)) :=
    rfl
  have step2 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 0 2 (r4 := fresh) (r5 := fresh)) = .step (control d m u 0 3 (r4 := fresh) (r5 := num m)) :=
    step_u64Use m rfl rfl
  have step3 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 0 3 (r4 := fresh) (r5 := num m)) = .step (control d m u 0 4 (r4 := bit (limitZero m)) (r5 := fresh)) :=
    rfl
  exact .next (.next (.next (.next (.refl) step0) step1) step2) step3

private theorem traceIfZero (d m : BitVec 64) (u : Bool)
    (h : limitZero m = true) :
    Executes Captured.body_0 (control d m u 0 4 (r4 := bit (limitZero m)) (r5 := fresh))
      (.bool (Spec.shouldKeep d m u)) := by
  rw [expectedIfZero d m u h]
  have step0 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 0 4 (r4 := bit (limitZero m)) (r5 := fresh)) = .step (control d m u 1 0 (r4 := fresh) (r5 := fresh)) :=
    by rw [h] <;> rfl
  have step1 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 1 0 (r4 := fresh) (r5 := fresh)) = .step (control d m u 1 1 (r4 := fresh)) :=
    rfl
  have step2 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 1 1 (r4 := fresh)) = .step (control d m u 1 2 (r4 := fresh) (r6 := fresh)) :=
    rfl
  have step3 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 1 2 (r4 := fresh) (r6 := fresh)) = .step (control d m u 1 3 (r4 := fresh) (r6 := bit u)) :=
    rfl
  have step4 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 1 3 (r4 := fresh) (r6 := bit u)) = .step (control d m u 1 4 (out := bit (!u)) (r4 := fresh) (r6 := fresh)) :=
    rfl
  have step5 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 1 4 (out := bit (!u)) (r4 := fresh) (r6 := fresh)) = .step (control d m u 1 5 (out := bit (!u)) (r4 := fresh)) :=
    rfl
  have step6 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 1 5 (out := bit (!u)) (r4 := fresh)) = .step (control d m u 3 0 (out := bit (!u)) (r4 := fresh)) :=
    rfl
  have step7 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 3 0 (out := bit (!u)) (r4 := fresh)) = .step (control d m u 3 1 (out := bit (!u))) :=
    rfl
  exact .next step0 (.next step1 (.next step2 (.next step3 (.next step4 (.next step5 (.next step6 (.next step7 (.ret rfl))))))))

private theorem traceIfPositive (d m : BitVec 64) (u : Bool)
    (h : limitZero m = false) :
    Executes Captured.body_0 (control d m u 0 4 (r4 := bit (limitZero m)) (r5 := fresh))
      (.bool (Spec.shouldKeep d m u)) := by
  rw [expectedIfPositive d m u h]
  have step0 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 0 4 (r4 := bit (limitZero m)) (r5 := fresh)) = .step (control d m u 2 0 (r4 := fresh) (r5 := fresh)) :=
    by rw [h] <;> rfl
  have step1 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 0 (r4 := fresh) (r5 := fresh)) = .step (control d m u 2 1 (r4 := fresh)) :=
    rfl
  have step2 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 1 (r4 := fresh)) = .step (control d m u 2 2 (r4 := fresh) (r7 := fresh)) :=
    rfl
  have step3 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 2 (r4 := fresh) (r7 := fresh)) = .step (control d m u 2 3 (r4 := fresh) (r7 := num d)) :=
    step_u64Use d rfl rfl
  have step4 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 3 (r4 := fresh) (r7 := num d)) = .step (control d m u 2 4 (r4 := fresh) (r7 := num d) (r8 := fresh)) :=
    rfl
  have step5 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 4 (r4 := fresh) (r7 := num d) (r8 := fresh)) = .step (control d m u 2 5 (r4 := fresh) (r7 := num d) (r8 := num m)) :=
    step_u64Use m rfl rfl
  have step6 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 5 (r4 := fresh) (r7 := num d) (r8 := num m)) = .step (control d m u 2 6 (out := bit (below d m)) (r4 := fresh) (r7 := fresh) (r8 := fresh)) :=
    rfl
  have step7 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 6 (out := bit (below d m)) (r4 := fresh) (r7 := fresh) (r8 := fresh)) = .step (control d m u 2 7 (out := bit (below d m)) (r4 := fresh) (r7 := fresh)) :=
    rfl
  have step8 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 7 (out := bit (below d m)) (r4 := fresh) (r7 := fresh)) = .step (control d m u 2 8 (out := bit (below d m)) (r4 := fresh)) :=
    rfl
  have step9 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 2 8 (out := bit (below d m)) (r4 := fresh)) = .step (control d m u 3 0 (out := bit (below d m)) (r4 := fresh)) :=
    rfl
  have step10 : evalStep (bodyProg Captured.body_0) 0
      (control d m u 3 0 (out := bit (below d m)) (r4 := fresh)) = .step (control d m u 3 1 (out := bit (below d m))) :=
    rfl
  exact .next step0 (.next step1 (.next step2 (.next step3 (.next step4 (.next step5 (.next step6 (.next step7 (.next step8 (.next step9 (.next step10 (.ret rfl)))))))))))

private theorem execution (d m : BitVec 64) (u : Bool) :
    Executes Captured.body_0
      (mkState 0 0 (initLocalsLoop Captured.body_0 (Spec.query d m u).args
        0 Captured.body_0.locals))
      (.bool (Spec.shouldKeep d m u)) := by
  change Executes Captured.body_0 (control d m u 0 0) _
  apply executes_prepend (prefixTrace d m u)
  cases h : limitZero m with
  | false => simpa only [h] using traceIfPositive d m u h
  | true => simpa only [h] using traceIfZero d m u h

theorem totalCorrectness : Spec.respectsLimit Captured.program := by
  intro d m u
  let call := Spec.query d m u
  let entry := entryProgForBody Captured.program 0
  let start := mkState 0 0
    (initLocalsLoop Captured.body_0 call.args 0 Captured.body_0.locals)
  let ⟨fuel, run⟩ := executes_iff_wpState.mp (execution d m u)
  have init : initState entry call = .ok (retagDefId 0 start) :=
    initState_entryProgForBody rfl rfl (withValidArgs d m u)
  have entryRun : execProg entry fuel call
      (fun outcome => outcome = Spec.expected d m u) := by
    unfold execProg
    rw [init]
    exact execOutcomeState_entryProg_of_noFault (body := Captured.body_0)
      rfl (isSingleFrame0_mkState 0 0 _) run
  have ⟨post, terminates, out, returned, result⟩ :=
    wellFormed_and_spec_of_wp entry call fuel
      (fun outcome => outcome = Spec.expected d m u) (wpProg_of_execProg entryRun)
  exact ⟨post, terminates, result ▸ returned⟩

public theorem verify : Expected.claim := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, ?_, totalCorrectness⟩
  intro id body found
  cases id with
  | zero =>
      have same : Captured.program.bodies[0] = body := Option.some.inj found
      subst body
      refine ⟨found, rfl, ?_⟩
      intro args valid _
      have ⟨d, m, u, h⟩ := inputShape args valid
      rw [h]
      exact (totalCorrectness d m u).1.1
  | succ id => cases found

end Proof
