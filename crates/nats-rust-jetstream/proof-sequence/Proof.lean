-- SPDX-License-Identifier: Apache-2.0
-- Proof interface based on the Anneal scalar starter, Copyright 2026 The Fuchsia Authors.
module
prelude
public import Expected
import Anneal.MirWp

namespace Proof
open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

private noncomputable abbrev P := entryProgForBody Captured.program 0
private abbrev u : LocalSlot := .immediate none
private abbrev d : LocalSlot := .dead
private abbrev unit : LocalSlot := .immediate (some .unit)
private abbrev v (x : BitVec 128) : LocalSlot := .immediate (some (Spec.value x))
private abbrev b (x : Bool) : LocalSlot := .immediate (some (.bool x))
private abbrev ls (c : BitVec 128) (g : Bool) (e : BitVec 128) (temps : List LocalSlot) : List LocalSlot :=
  u :: v c :: b g :: v e :: temps

private theorem step {fuel : Nat} {s : State} (t : State)
    (h : evalStep P 0 s = .step t) {post : TerminalOut → Prop}
    (next : execState P fuel t post) : execState P (fuel+1) s post := by
  unfold execState execOutcomeState Anneal.Framework.StepWp.execStepOutcome
  rw [Anneal.Framework.StepWp.execStepPred_succ_iff, h]
  exact next

private noncomputable def assign (bb idx dst : Nat) (slots : List LocalSlot) (x : BitVec 128) :
    StepResult State TerminalOut :=
  match writePlace slots entryMemory dst (.int .i64 false) (Spec.value x) with
  | .error k => .fault k
  | .ok (ls,m) => .step (mkState bb (idx+1) ls 0 m)

private theorem copy (bb idx dst : Nat) (slots target : List LocalSlot) (x : BitVec 128)
    (bound : x.toNat < 18446744073709551616)
    (ev : evalStep P 0 (mkState bb idx slots) = assign bb idx dst slots x)
    (src : Trusted.MirSemantics.getElem? slots dst = some u)
    (written : setElem? slots dst (v x) = some target) :
    evalStep P 0 (mkState bb idx slots) = .step (mkState bb (idx+1) target) := by
  have ok : checkVal (Spec.value x) (.int .i64 false) = true := checkVal_scalar_of_toNat_lt bound
  rw [ev]
  unfold assign writePlace
  rw [ite_bool_false (by rw [ok]; rfl),src]
  unfold v at written
  rw [written]

private theorem initial (c : BitVec 128) (g : Bool) (e : BitVec 128)
    (hc : c.toNat < 18446744073709551616) (he : e.toNat < 18446744073709551616) :
    initState P (Spec.query c g e) = .ok (mkState 0 0
      (ls c g e [d,d,d,d,d,u,d,d,d,u,d])) := by
  have valid : ValidEntryArgs Captured.body_0 (Spec.query c g e).args := by
    change checkArgsMatch [Spec.value c, .bool g, Spec.value e] [.int .i64 false,.bool,.int .i64 false] = true
    have a : checkVal (Spec.value c) (.int .i64 false) = true := checkVal_scalar_of_toNat_lt hc
    have z : checkVal (Spec.value e) (.int .i64 false) = true := checkVal_scalar_of_toNat_lt he
    simp only [checkArgsMatch,a,z] <;> rfl
  exact initState_eq_ok (body := Captured.body_0) (p := P) rfl rfl valid

private theorem ofNatToNat (c : BitVec 128) : BitVec.ofNat 128 c.toNat = c :=
  bitVec_eq_of_toNat_eq (Nat.mod_eq_of_lt c.isLt)

private theorem intEq (a z : Nat) :
    (Int.ofNat a == Int.ofNat z) = (a == z) := by
  cases h : (a == z)
  · apply beq_eq_false_iff_ne.mpr
    intro eq
    injection eq with same
    exact (beq_eq_false_iff_ne.mp h) same
  · exact beq_iff_eq.mpr (congrArg Int.ofNat (beq_iff_eq.mp h))

private theorem increment (c : BitVec 128) (g : Bool) (e : BitVec 128)
    (hc : c.toNat < 18446744073709551616) (hm : (c.toNat == 18446744073709551615) = false) :
    evalStep P 0 (mkState 6 6 (ls c g e [d,d,d,d,d,u,d,d,d,u,v c])) =
      .step (mkState 6 7 [v (BitVec.ofNat 128 (c.toNat+1)),v c,b g,v e,d,d,d,d,d,u,d,d,d,u,u]) := by
  have below : c.toNat < 18446744073709551615 :=
    Nat.lt_of_le_of_ne (Nat.le_of_lt_succ hc) (beq_eq_false_iff_ne.mp hm)
  have bounded : c.toNat+1 < 18446744073709551616 := Nat.succ_lt_succ below
  let next := BitVec.ofNat 128 (c.toNat + 1)
  have hn : next.toNat < 18446744073709551616 :=
    Nat.lt_of_le_of_lt (Nat.mod_le _ _) bounded
  have sum : evalBinOp .add (Spec.value c) (Spec.value (BitVec.ofNat 128 1)) =
      .ok (Spec.value next) := by
    unfold Spec.value
    rw [evalBinOp_add_unsigned_eq .i64 (b₁:=c) (b₂:=BitVec.ofNat 128 1) hc (by decide)]
    change Except.ok (Spec.value (BitVec.ofNat 128 ((c.toNat+1) % 18446744073709551616))) = _
    rw [Nat.mod_eq_of_lt bounded]
    rfl
  let slots := ls c g e [d,d,d,d,d,u,d,d,d,u,u]
  have calcAdd : evalRvalue Captured.body_0.locals
      (ls c g e [d,d,d,d,d,u,d,d,d,u,v c]) entryMemory (.int .i64 false)
      (.binaryOp .add (.move ⟨14,[]⟩)
        (.constant ⟨.int .i64 false, .scalar (BitVec.ofNat 128 1)⟩)) =
      .ok (Spec.value next,slots,entryMemory) := by
    change (match evalBinOp .add (Spec.value c) (Spec.value (BitVec.ofNat 128 1)) with
      | .error k => Except.error k
      | .ok val => Except.ok (val,slots,entryMemory)) = _
    rw [sum]
  have ok : checkVal (Spec.value next) (.int .i64 false) = true := checkVal_scalar_of_toNat_lt hn
  unfold evalStep activeFrameBody attachCallers evalStatement
  dsimp only [P,entryProgForBody,Captured.program,Captured.body_0, Trusted.MirSemantics.getElem?, mkState]
  rw [ite_bool_false (rfl : (!([].isEmpty)) = false)]
  dsimp only [Captured.body_0] at calcAdd
  rw [calcAdd]
  dsimp only
  unfold writePlace
  rw [ite_bool_false (by rw [ok]; rfl)]
  rfl

private theorem finish (c : BitVec 128) (g : Bool) (e : BitVec 128)
    (hc : c.toNat < 18446744073709551616)
    (hg : (g && !(e.toNat == c.toNat)) = false) (fuel : Nat) :
    execState P (fuel+16) (mkState 4 7 (ls c g e [d,d,d,d,d,u,unit,u,u,u,d]))
      (fun out => out = Spec.result c g e) := by
  apply step (mkState 4 8 (ls c g e [d,d,d,d,d,u,unit,u,v c,u,d]))
  · exact copy 4 7 12 _ _ c hc rfl rfl rfl
  apply step (mkState 4 9 (ls c g e [d,d,d,d,d,u,unit,b (c.toNat == 18446744073709551615),u,u,d]))
  · have cmp : (decodeScalar ⟨.i64,false,c⟩ == Int.ofNat 18446744073709551615) =
        (c.toNat == 18446744073709551615) := by
      rw [decodeScalar_unsigned_of_lt (w:=.i64) (b:=c) hc]
      exact intEq _ _
    rw [← cmp]
    rfl
  unfold Spec.result Spec.next
  rw [ite_bool_false hg]
  cases hm : (c.toNat == 18446744073709551615)
  · change execState P (fuel+8) (mkState 6 5 (ls c g e [d,d,d,d,d,u,d,d,d,u,u])) _
    apply step (mkState 6 6 (ls c g e [d,d,d,d,d,u,d,d,d,u,v c]))
    · exact copy 6 5 14 _ _ c hc rfl rfl rfl
    apply step _ (increment c g e hc hm)
    rfl
  · change execState P (fuel+12) (mkState 5 1 (ls c g e [d,d,d,d,d,u,unit,u,d,u,d])) _
    apply step (mkState 5 2 [v c,v c,b g,v e,d,d,d,d,d,u,unit,u,d,u,d])
    · exact copy 5 1 0 _ _ c hc rfl rfl rfl
    rw [ite_bool_true rfl,ofNatToNat]
    rfl

theorem execution (c : BitVec 128) (guarded : Bool) (e : BitVec 128)
    (hc : c.toNat < 18446744073709551616) (he : e.toNat < 18446744073709551616) :
    execProg (entryProgForBody Captured.program 0) 64
      (Spec.query c guarded e) (fun outcome => outcome = Spec.result c guarded e) := by
  unfold execProg
  rw [initial c guarded e hc he]
  cases guarded
  · exact finish c false e hc rfl 37
  · change execState P 58 (mkState 1 2 (ls c true e [unit,u,u,u,d,u,d,d,d,u,d])) _
    apply step (mkState 1 3 (ls c true e [unit,u,u,v e,d,u,d,d,d,u,d]))
    · exact copy 1 2 7 _ _ e he rfl rfl rfl
    change execState P 56 (mkState 1 4 (ls c true e [unit,u,u,v e,u,u,d,d,d,u,d])) _
    apply step (mkState 1 5 (ls c true e [unit,u,u,v e,v c,u,d,d,d,u,d]))
    · exact copy 1 4 8 _ _ c hc rfl rfl rfl
    apply step (mkState 1 6 (ls c true e [unit,u,b (!(e.toNat == c.toNat)),u,u,u,d,d,d,u,d]))
    · have cmp : (decodeScalar ⟨.i64,false,e⟩ != decodeScalar ⟨.i64,false,c⟩) =
          (!(e.toNat == c.toNat)) := by
        rw [decodeScalar_unsigned_of_lt (w:=.i64) (b:=e) he,decodeScalar_unsigned_of_lt (w:=.i64) (b:=c) hc]
        exact congrArg Bool.not (intEq _ _)
      rw [← cmp]
      rfl
    cases hm : (!(e.toNat == c.toNat))
    · exact finish c true e hc hm 27
    · change execState P 51 (mkState 2 2 (ls c true e [unit,u,u,d,d,u,d,d,d,u,d])) _
      apply step (mkState 2 3 [v c,v c,b true,v e,unit,u,u,d,d,u,d,d,d,u,d])
      · exact copy 2 2 0 _ _ c hc rfl rfl rfl
      unfold Spec.result Spec.next
      rw [hm,ite_bool_true (rfl : (true && true) = true),ofNatToNat]
      rfl

theorem totalCorrectness : Spec.sequenceContract Captured.program := by
  intro c guarded e hc he
  have ⟨post, terminates, out, returned, result⟩ :=
    wellFormed_and_spec_of_wp (entryProgForBody Captured.program 0)
      (Spec.query c guarded e) 64 (fun outcome => outcome = Spec.result c guarded e)
      (wpProg_of_execProg (execution c guarded e hc he))
  exact ⟨post, terminates, result ▸ returned⟩

private theorem inputShape (args : List Val)
    (valid : ValidEntryArgs Captured.body_0 args) :
    ∃ c g e, args = (Spec.query c g e).args ∧ c.toNat < 18446744073709551616 ∧
      e.toNat < 18446744073709551616 := by
  change checkArgsMatch args [.int .i64 false, .bool, .int .i64 false] = true at valid
  let ⟨va, ra, ha, ta, oka⟩ := checkArgsMatch_cons_iff.mp valid
  let ⟨vb, rb, hb, tb, okb⟩ := checkArgsMatch_cons_iff.mp oka
  let ⟨vc, rc, hc, tc, okc⟩ := checkArgsMatch_cons_iff.mp okb
  let ⟨a, ea, ba⟩ := checkVal_int_iff.mp ta
  let ⟨b, eb⟩ := checkVal_bool_iff.mp tb
  let ⟨c, ec, bc⟩ := checkVal_int_iff.mp tc
  refine ⟨a,b,c,?_,?_,?_⟩
  · rw [ha,hb,hc,ea,eb,ec,checkArgsMatch_nil_iff.mp okc] <;> rfl
  · rw [← ba,toNat_truncateBits]
    exact Nat.mod_lt _ (by decide)
  · rw [← bc,toNat_truncateBits]
    exact Nat.mod_lt _ (by decide)

public theorem verify : Expected.claim := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, ?_, totalCorrectness⟩
  intro id body found
  cases id with
  | zero =>
      have same : Captured.program.bodies[0] = body := Option.some.inj found
      subst body
      refine ⟨found, rfl, ?_⟩
      intro args valid _
      have ⟨c,g,e,h,hc,he⟩ := inputShape args valid
      rw [h]
      exact (totalCorrectness c g e hc he).1.1
  | succ id => cases found
end Proof
