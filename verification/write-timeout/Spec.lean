-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Trusted.MirSemantics

@[expose] public section

namespace Spec

open Trusted.MirAst Trusted.MirSemantics

/-- Explicit specification at the expiry boundary. A retry is permitted
    only if this client's policy allows it and the expired attempt advanced.
    The observation that the session is still live is checked by the caller. -/
def retryAllowed : Bool → Bool → Bool
  | false, _ => false
  | true, false => false
  | true, true => true

def query (enabled progress : Bool) : Query :=
  { args := [.bool enabled, .bool progress] }

def expected (enabled progress : Bool) : TerminalOut :=
  .returned ⟨.bool (retryAllowed enabled progress), ⟨[]⟩⟩

noncomputable def respectsRetry (program : Program) : Prop :=
  ∀ enabled progress : Bool,
    let entry := entryProgForBody program 0
    let call := query enabled progress
    let returned := expected enabled progress
    SatisfiesPost entry call (fun outcome => outcome = returned) ∧
      (¬ Diverges entry call) ∧ Behavior entry call returned

noncomputable def specs : Specs :=
  ⟨fun _ _ => True, respectsRetry⟩

end Spec

end
