# NATS wildcard-step verification

This proof targets one Rust function, not the NATS server or even the complete
subject matcher. The request reads the production file
../../src/subject/decision.rs directly. The application
compiles the same file as the decision module from src/subject.rs; no model,
generated surrogate, or translated implementation substitutes for that file.

## Contract

Inputs are four Booleans: a next subject token exists, the filter token is a
terminal >, the filter token is *, and the tokens compare equal. Every
combination is covered, including combinations that cannot arise from real
tokens. The outcomes are:

| Condition (in priority order) | Returned code |
| --- | ---: |
| No token exists | 0, reject |
| Terminal > | 2, consume the suffix |
| Single-token wildcard or tokens compare equal | 1, consume exactly one |
| Otherwise | 0, reject |

The theorem requires a normal return with that code, no divergent behavior,
and the same result for every admissible execution. Nothing is assumed about
the input flags. It checks the captured Rust MIR via Anneal's proof rules and
kernel replay, not just the table in Spec.lean. Tokenization, validation and
the correspondence between a string pattern and the four flags are outside
the theorem, as are broker behavior and other NATS semantics.

## Run

With Cargo and upstream's supported x86-64 Linux toolchain:

    cargo install --locked --version 0.2.0-alpha.18 cargo-anneal
    cargo anneal setup
    python3 verify.py proof-run

Use a fresh output directory. The script checks that the clean receipt targets
the product file's SHA-256, admits OS sandbox containment, and confirms exact
Lean statement replay. It then changes the terminal-wildcard return to the
one-token return on an isolated copy. The unchanged proof must fail to
elaborate for that mutant; a setup or capture failure does not count. The
product file is not edited. An untainted success is still an alpha result,
subject to the assumptions and limits printed in the receipt.

The standalone matcher regression is separate:

    python3 compare_matcher.py baseline.rs ../..

It requires only Rust and Python, runs unit tests on both before/after
versions, and compares a deterministic set of 105,740 valid pattern/subject
pairs. This checks for refactoring regressions, not Go/Rust server parity.

Proof scaffolding follows the pinned cargo-anneal scalar starter,
Copyright 2026 The Fuchsia Authors, used under Apache-2.0.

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
