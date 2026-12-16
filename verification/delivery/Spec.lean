-- SPDX-License-Identifier: Apache-2.0
module
prelude
public import Trusted.MirSemantics

@[expose] public section

namespace Spec

open Trusted.MirAst Trusted.MirSemantics

/-- The result reflects the stated mathematical condition, not the Rust MIR.
    Every 64-bit pair is allowed; a positive cap applies to total deliveries. -/
def shouldKeep (delivered maximum : BitVec 64) (unsub : Bool) : Bool :=
  decide ((unsub = false ∧ maximum.toNat = 0) ∨ delivered.toNat < maximum.toNat)

noncomputable def u64Arg (bits : BitVec 64) : Val :=
  .scalar ⟨.i64, false, bvZeroExtend 128 bits⟩

noncomputable def query (delivered maximum : BitVec 64) (unsub : Bool) : Query :=
  { args := [u64Arg delivered, u64Arg maximum, .bool unsub] }

def expected (delivered maximum : BitVec 64) (unsub : Bool) : TerminalOut :=
  .returned ⟨.bool (shouldKeep delivered maximum unsub), ⟨[]⟩⟩

/-- No precondition on inputs. Require universal postcondition, termination,
    and existence of the specified normal return. -/
noncomputable def respectsLimit (p : Program) : Prop :=
  ∀ (delivered maximum : BitVec 64) (unsub : Bool),
    let entry := entryProgForBody p 0
    let call := query delivered maximum unsub
    let output := expected delivered maximum unsub
    SatisfiesPost entry call (fun recorded => recorded = output) ∧
      (¬ Diverges entry call) ∧ Behavior entry call output

noncomputable def specs : Specs :=
  ⟨fun _ _ => True, respectsLimit⟩

end Spec

end
