-- SPDX-License-Identifier: Apache-2.0
-- Interface adapted from the Anneal scalar starter, Copyright 2026 The Fuchsia Authors.
module
prelude
public import Trusted.MirSemantics

@[expose] public section
namespace Spec
open Trusted.MirAst Trusted.MirSemantics

def decideRestore (integrity available : Bool) (bytes : Nat) : Bool :=
  integrity && available && (decide (8 ≤ bytes) && decide (bytes ≤ 16777216))

def value (x : BitVec 128) : Val := .scalar ⟨.i64,false,x⟩
def query (a b : Bool) (x : BitVec 128) : Query := { args := [.bool a, .bool b, value x] }
def result (a b : Bool) (x : BitVec 128) : TerminalOut :=
  .returned ⟨.bool (decideRestore a b x.toNat),⟨[]⟩⟩
def valid (x : BitVec 128) : Prop := x.toNat < 18446744073709551616

noncomputable def restoreContract (p : Program) : Prop :=
  ∀ (a b : Bool) (x : BitVec 128), valid x →
    let entry := entryProgForBody p 0
    let q := query a b x
    let out := result a b x
    SatisfiesPost entry q (fun r => r = out) ∧ ¬ Diverges entry q ∧ Behavior entry q out

noncomputable def specs : Specs := ⟨fun _ _ => True,restoreContract⟩
end Spec
end
