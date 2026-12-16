-- SPDX-License-Identifier: Apache-2.0
-- Interface adapted from the Anneal scalar starter, Copyright 2026 The Fuchsia Authors.
module
prelude
public import Expected
import Anneal.MirWp
import Init.Data.Int.Order

namespace Proof
open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

private noncomputable abbrev P := entryProgForBody Captured.program 0
private abbrev u : LocalSlot := .immediate none
private abbrev d : LocalSlot := .dead
private abbrev num (x : BitVec 128) : LocalSlot := .immediate (some (Spec.value x))
private abbrev bit (x : Bool) : LocalSlot := .immediate (some (.bool x))
private def slots (a b : Bool) (x : BitVec 128) (marks : List (Nat × LocalSlot)) : List LocalSlot :=
  (List.range 12).map (fun n => (marks.lookup n).getD ([u,bit a,bit b,num x][n]?.getD d))
private noncomputable def st (a b : Bool) (x : BitVec 128) (pc : Nat) (marks : List (Nat × LocalSlot)) : State :=
  mkState 0 pc (slots a b x marks)

private theorem hop {fuel : Nat} {s : State} (target : State)
    (h : evalStep P 0 s = .step target) {post : TerminalOut → Prop}
    (next : execState P fuel target post) : execState P (fuel+1) s post := by
  unfold execState execOutcomeState Anneal.Framework.StepWp.execStepOutcome
  rw [Anneal.Framework.StepWp.execStepPred_succ_iff,h]
  exact next

private noncomputable def assign (idx dst : Nat) (ls : List LocalSlot) (x : BitVec 128) :
    StepResult State TerminalOut :=
  match writePlace ls entryMemory dst (.int .i64 false) (Spec.value x) with
  | .error k => .fault k
  | .ok (ls,m) => .step (mkState 0 (idx+1) ls 0 m)

private theorem copy (idx dst : Nat) (ls target : List LocalSlot) (x : BitVec 128)
    (bound : Spec.valid x)
    (ev : evalStep P 0 (mkState 0 idx ls) = assign idx dst ls x)
    (src : Trusted.MirSemantics.getElem? ls dst = some u)
    (written : setElem? ls dst (num x) = some target) :
    evalStep P 0 (mkState 0 idx ls) = .step (mkState 0 (idx+1) target) := by
  have ok : checkVal (Spec.value x) (.int .i64 false) = true := checkVal_scalar_of_toNat_lt bound
  rw [ev]
  unfold assign writePlace
  rw [ite_bool_false (by rw [ok]; rfl),src]
  unfold num at written
  rw [written]

private theorem initial (a b : Bool) (x : BitVec 128) (hx : Spec.valid x) :
    initState P (Spec.query a b x) = .ok (st a b x 0 []) := by
  have valid : ValidEntryArgs Captured.body_0 (Spec.query a b x).args := by
    change checkArgsMatch [.bool a, .bool b, Spec.value x] [.bool, .bool, .int .i64 false] = true
    exact checkArgsMatch_cons_iff.mpr ⟨_,_,rfl,checkVal_bool_iff.mpr ⟨a,rfl⟩,
      checkArgsMatch_cons_iff.mpr ⟨_,_,rfl,checkVal_bool_iff.mpr ⟨b,rfl⟩,
        checkArgsMatch_cons_iff.mpr ⟨_,_,rfl,checkVal_scalar_of_toNat_lt hx,rfl⟩⟩⟩
  exact initState_eq_ok (body := Captured.body_0) (p := P) rfl rfl valid

private noncomputable def int64 (x : BitVec 128) : Int := decodeScalar ⟨.i64,false,x⟩
private noncomputable def le64 (a b : BitVec 128) : Bool := decide (int64 a ≤ int64 b)
private theorem comparisonLe (a b : BitVec 128) (ha : Spec.valid a) (hb : Spec.valid b) :
    le64 a b = decide (a.toNat ≤ b.toNat) := by
  unfold le64 int64
  rw [decodeScalar_unsigned_of_lt (w:=.i64) (b:=a) ha, decodeScalar_unsigned_of_lt (w:=.i64) (b:=b) hb]
  cases Nat.decLe a.toNat b.toNat with
  | isTrue h => exact decide_eq_true (Int.ofNat_le.mpr h)
  | isFalse h => exact decide_eq_false (fun z => h (Int.ofNat_le.mp z))

private abbrev lower : BitVec 128 := BitVec.ofNat 128 8
private abbrev upper : BitVec 128 := BitVec.ofNat 128 16777216
private noncomputable abbrev lo (x : BitVec 128) : Bool := le64 lower x
private noncomputable abbrev hi (x : BitVec 128) : Bool := le64 x upper

private theorem execution (a b : Bool) (x : BitVec 128) (hx : Spec.valid x) :
    execProg P 64 (Spec.query a b x) (fun outcome => outcome = Spec.result a b x) := by
  unfold execProg
  rw [initial a b x hx]
  apply hop (st a b x 1 [(4,u)])
  · rfl
  apply hop (st a b x 2 [(4,u),(5,u)])
  · rfl
  apply hop (st a b x 3 [(4,u),(5,bit a)])
  · rfl
  apply hop (st a b x 4 [(4,u),(5,bit a),(6,u)])
  · rfl
  apply hop (st a b x 5 [(4,u),(5,bit a),(6,bit b)])
  · rfl
  apply hop (st a b x 6 [(4,bit (a && b)),(5,u),(6,u)])
  · rfl
  apply hop (st a b x 7 [(4,bit (a && b)),(5,u)])
  · rfl
  apply hop (st a b x 8 [(4,bit (a && b))])
  · rfl
  apply hop (st a b x 9 [(4,bit (a && b)),(7,u)])
  · rfl
  apply hop (st a b x 10 [(4,bit (a && b)),(7,u),(8,u)])
  · rfl
  apply hop (st a b x 11 [(4,bit (a && b)),(7,u),(8,u),(9,u)])
  · rfl
  apply hop (st a b x 12 [(4,bit (a && b)),(7,u),(8,u),(9,num x)])
  · exact copy 11 9 _ _ x hx rfl rfl rfl
  apply hop (st a b x 13 [(4,bit (a && b)),(7,u),(8,bit (lo x)),(9,u)])
  · rfl
  apply hop (st a b x 14 [(4,bit (a && b)),(7,u),(8,bit (lo x))])
  · rfl
  apply hop (st a b x 15 [(4,bit (a && b)),(7,u),(8,bit (lo x)),(10,u)])
  · rfl
  apply hop (st a b x 16 [(4,bit (a && b)),(7,u),(8,bit (lo x)),(10,u),(11,u)])
  · rfl
  apply hop (st a b x 17 [(4,bit (a && b)),(7,u),(8,bit (lo x)),(10,u),(11,num x)])
  · exact copy 16 11 _ _ x hx rfl rfl rfl
  apply hop (st a b x 18 [(4,bit (a && b)),(7,u),(8,bit (lo x)),(10,bit (hi x)),(11,u)])
  · rfl
  apply hop (st a b x 19 [(4,bit (a && b)),(7,u),(8,bit (lo x)),(10,bit (hi x))])
  · rfl
  apply hop (st a b x 20 [(4,bit (a && b)),(7,bit (lo x && hi x)),(8,u),(10,u)])
  · rfl
  apply hop (st a b x 21 [(4,bit (a && b)),(7,bit (lo x && hi x)),(8,u)])
  · rfl
  apply hop (st a b x 22 [(4,bit (a && b)),(7,bit (lo x && hi x))])
  · rfl
  apply hop (st a b x 23 [(0,bit ((a && b) && (lo x && hi x))),(4,u),(7,u)])
  · rfl
  apply hop (st a b x 24 [(0,bit ((a && b) && (lo x && hi x))),(4,u)])
  · rfl
  apply hop (st a b x 25 [(0,bit ((a && b) && (lo x && hi x)))])
  · rfl
  have hLo : lo x = decide (8 ≤ x.toNat) := comparisonLe lower x (by unfold Spec.valid; decide) hx
  have hHi : hi x = decide (x.toNat ≤ 16777216) := comparisonLe x upper hx (by unfold Spec.valid; decide)
  unfold Spec.result Spec.decideRestore
  rw [hLo,hHi]
  rfl

private theorem totalCorrectness : Spec.restoreContract Captured.program := by
  intro a b x hx
  have ⟨post,terminates,out,returned,h⟩ := wellFormed_and_spec_of_wp P (Spec.query a b x) 64
    (fun outcome => outcome = Spec.result a b x) (wpProg_of_execProg (execution a b x hx))
  exact ⟨post,terminates,h ▸ returned⟩

private theorem inputShape (args : List Val) (valid : ValidEntryArgs Captured.body_0 args) :
    ∃ a b x, args = (Spec.query a b x).args ∧ Spec.valid x := by
  change checkArgsMatch args [.bool,.bool,.int .i64 false] = true at valid
  let ⟨va,ra,ha,ta,r1⟩ := checkArgsMatch_cons_iff.mp valid
  let ⟨vb,rb,hb,tb,r2⟩ := checkArgsMatch_cons_iff.mp r1
  let ⟨vx,rx,hh,tx,r3⟩ := checkArgsMatch_cons_iff.mp r2
  let ⟨a,aa⟩ := checkVal_bool_iff.mp ta
  let ⟨b,bb⟩ := checkVal_bool_iff.mp tb
  let ⟨x,xx,kx⟩ := checkVal_int_iff.mp tx
  refine ⟨a,b,x,?_,?_⟩
  · rw [ha,hb,hh,aa,bb,xx,checkArgsMatch_nil_iff.mp r3] <;> rfl
  · unfold Spec.valid
    rw [← kx,toNat_truncateBits]
    exact Nat.mod_lt _ (by decide)

public theorem verify : Expected.claim := by
  refine ⟨rfl,rfl,rfl,rfl,rfl,rfl,?_,totalCorrectness⟩
  intro id body found
  cases id with
  | zero =>
      have same : Captured.program.bodies[0] = body := Option.some.inj found
      subst body
      refine ⟨found,rfl,?_⟩
      intro args valid _
      have ⟨a,b,x,h,hx⟩ := inputShape args valid
      rw [h]
      exact (totalCorrectness a b x hx).1.1
  | succ id => cases found
end Proof
