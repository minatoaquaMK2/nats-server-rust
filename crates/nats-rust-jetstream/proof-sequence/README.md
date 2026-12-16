# JetStream sequence precondition: selected-unit contract

This fixture checks **the Rust leaf actually called by Stream::append**, not
a second implementation. The request names ../src/sequence_step.rs directly.
Its source SHA-256, selection, exact theorem type, replay kernel and lack of
"sorry" declarations are checked before any negative control is counted.

The Lean specification operates on natural numbers. For every pair of
unsigned 64-bit integers and either value of the guard (2^129 inputs):

* a present mismatching expected sequence returns the old sequence;
* an exhausted sequence returns the old sequence, with or without a guard;
* all other inputs return the old sequence plus one, without wrapping.

The proof follows the captured MIR assignments, both short-circuit branches,
the max-value comparison, and addition. It derives a strict arithmetic bound
before removing the modulo. It requires normal return, the exact postcondition
and absence of divergence. Thirty-two or more scalar tests are not a proof;
the Rust boundary regression and this theorem are separate checks.

**Outside scope:** parsing the headers into these parameters, deduplication,
subject-specific guards, rejection error mapping, storage, concurrent broker
ordering, acknowledgments, the calling function and the rest of NATS.
This is not a proof of JetStream durability or Go/Rust equivalence.

## Reproduce

Use x86-64 Linux and cargo-anneal 0.2.0-alpha.18 with its pinned setup.

    cargo install --locked --version 0.2.0-alpha.18 cargo-anneal
    cargo anneal setup
    python3 verify.py verify-run

Use a fresh output directory. The script first verifies the actual production
file, then separately captures two isolated mutations with the unchanged
specification and proof: invert the compare-and-set guard, and skip a sequence
number. Failure to capture, missing tools and sandbox errors are not accepted
as a negative control. A verified selected unit is still subject to the alpha
tool's caveats, trusted base, model and scope.

On the original test computer the strict run stopped at **sandbox**. The
documented, explicitly selected local experiment on reviewed source returned
**tainted_selected_unit_verified**, not an assurance result. Exact type and
con-ron replay succeeded, with zero proof holes. Both mutations failed during
proof checking. The distributed runner does not offer an uncontained diagnostic mode.
Never interpret a tainted receipt as a clean proof or bypass CI on its basis.

Proof scaffolding: Apache-2.0, based on the Anneal scalar starter,
Copyright 2026 The Fuchsia Authors.

## Independent inspection policy

The strict default permits **no** experimental Anneal features. The pinned
alpha capture currently declares three, so even a contained replay is not
a strict production result. A separate, explicitly lower-assurance research
policy permits only capture_alpha, mir_ast and mir_semantics:

    python3 verify.py --contained-alpha-profile proof-run-alpha

Both policies require the pinned tool, exact input and theorem checks,
untainted OS containment, con-ron kernel replay, no proof holes, and semantic
rejection of the isolated mutant(s). Neither accepts a sandbox setup failure
or an uncontained replay as successful verification.
