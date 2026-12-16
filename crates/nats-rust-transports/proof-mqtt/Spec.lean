-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Trusted.MirSemantics

@[expose] public section

namespace Spec

open Trusted.MirAst Trusted.MirSemantics

/-- One packet ID in one clean session. "Staged" means a copy exists.
    The event flag distinguishes PUBREL (true) from QoS 2 PUBLISH (false).
    Outcomes describe a decision, not an assertion that an I/O action ran. -/
inductive Action where
  | storeAndConfirm
  | repeatConfirmation
  | deliverAndComplete
  | repeatCompletion

def contract : Bool → Bool → Action
  | false, false => .storeAndConfirm
  | true,  false => .repeatConfirmation
  | true,  true  => .deliverAndComplete
  | false, true  => .repeatCompletion

def code : Action → Nat
  | .storeAndConfirm => 1
  | .repeatConfirmation => 2
  | .deliverAndComplete => 3
  | .repeatCompletion => 4

def query (staged release : Bool) : Query :=
  { args := [.bool staged, .bool release] }

def expected (staged release : Bool) : TerminalOut :=
  .returned
    ⟨.scalar ⟨.i8, false, BitVec.ofNat 128 (code (contract staged release))⟩, ⟨[]⟩⟩

/-- Every possible execution returns exactly the interface code. The
    function terminates, and at least one such return exists. -/
noncomputable def validStep (program : Program) : Prop :=
  ∀ staged release : Bool,
    let entry := entryProgForBody program 0
    let call := query staged release
    let result := expected staged release
    SatisfiesPost entry call (fun outcome => outcome = result) ∧
      (¬ Diverges entry call) ∧ Behavior entry call result

noncomputable def specs : Specs :=
  ⟨fun _ _ => True, validStep⟩

end Spec

end
