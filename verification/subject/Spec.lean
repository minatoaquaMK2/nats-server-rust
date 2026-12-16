-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Trusted.MirSemantics

@[expose] public section

namespace Spec

open Trusted.MirAst Trusted.MirSemantics

/-- The three interface outcomes, independent of MIR and its translation. -/
inductive Decision where
  | reject
  | advance
  | acceptTail

/-- All flag combinations are included, even if some are unreachable for
    real strings. In particular, missing input always rejects. -/
def tokenDecision : Bool → Bool → Bool → Bool → Decision
  | false, _, _, _ => .reject
  | true, true, _, _ => .acceptTail
  | true, false, true, _ => .advance
  | true, false, false, true => .advance
  | true, false, false, false => .reject

def decisionCode : Decision → Nat
  | .reject => 0
  | .advance => 1
  | .acceptTail => 2

def query (present tail star equal : Bool) : Query :=
  { args := [.bool present, .bool tail, .bool star, .bool equal] }

def expected (present tail star equal : Bool) : TerminalOut :=
  .returned
    ⟨.scalar ⟨.i8, false, BitVec.ofNat 128
      (decisionCode (tokenDecision present tail star equal))⟩, ⟨[]⟩⟩

/-- Universal total correctness at the extracted boundary. All observed
    returns have the required code; the function actually returns it. -/
noncomputable def respectsTokenDecision (program : Program) : Prop :=
  ∀ present tail star equal : Bool,
    let entry := entryProgForBody program 0
    let call := query present tail star equal
    let returned := expected present tail star equal
    SatisfiesPost entry call (fun outcome => outcome = returned) ∧
      (¬ Diverges entry call) ∧ Behavior entry call returned

noncomputable def specs : Specs :=
  ⟨fun _ _ => True, respectsTokenDecision⟩

end Spec

end
