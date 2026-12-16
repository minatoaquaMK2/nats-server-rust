-- SPDX-License-Identifier: Apache-2.0
-- Proof interface based on the Anneal scalar starter, Copyright 2026 The Fuchsia Authors.
module
prelude
public import Trusted.MirSemantics

@[expose] public section
namespace Spec
open Trusted.MirAst Trusted.MirSemantics

/-- Specification in mathematical natural numbers. A stale explicit
    precondition, or an exhausted u64 sequence, cannot advance the stream. -/
def next (current : Nat) (guarded : Bool) (expected : Nat) : Nat :=
  if guarded && !(expected == current) then current
  else if current == 18446744073709551615 then current
  else current + 1

def value (x : BitVec 128) : Val := .scalar ⟨.i64, false, x⟩

def query (current : BitVec 128) (guarded : Bool) (expected : BitVec 128) : Query :=
  { args := [value current, .bool guarded, value expected] }

def result (current : BitVec 128) (guarded : Bool) (expected : BitVec 128) : TerminalOut :=
  .returned ⟨value (BitVec.ofNat 128 (next current.toNat guarded expected.toNat)), ⟨[]⟩⟩

/-- The only constraints are the input Rust type bounds: all 2^129 combinations.
    The returned u64 denotes the same natural number; in particular no wrap. -/
noncomputable def sequenceContract (program : Program) : Prop :=
  ∀ (current : BitVec 128) (guarded : Bool) (expected : BitVec 128),
    current.toNat < 18446744073709551616 →
    expected.toNat < 18446744073709551616 →
    let entry := entryProgForBody program 0
    let call := query current guarded expected
    let returned := result current guarded expected
    SatisfiesPost entry call (fun outcome => outcome = returned) ∧
      (¬ Diverges entry call) ∧ Behavior entry call returned

noncomputable def specs : Specs :=
  ⟨fun _ _ => True, sequenceContract⟩
end Spec
end
