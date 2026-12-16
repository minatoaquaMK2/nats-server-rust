# Anneal check of the NATS subscription lifetime decision

The request captures the exact production function keep_subscription in
../../src/delivery.rs. The server calls it both when receiving
UNSUB and when deciding whether a delivered message exhausted a subscription
cap.

## Claim

For every 64-bit unsigned delivered count and maximum, and either value of
unsub, the function returns true exactly when:

    (!unsub && maximum == 0) || delivered < maximum

The zero maximum thus leaves a plain subscription unlimited, but UNSUB with a
zero maximum removes it immediately. The positive maximum is a total-delivery
cap, not an extra-message count. Equality with a positive cap removes the
subscription.

The verification considers symbolic BitVec 64 inputs, not sampled counts. It
bridges them to exact unsigned MIR scalars, checks every transition of both
control-flow branches, and uses Anneal's WP soundness theorem for termination,
fault-freedom, and the exact return. The safety proof also shows all valid MIR
argument representations fit that domain. The predicate is specified using
natural-number arithmetic separately from the Rust comparator. It does not
verify tokenization, how Rust obtains the delivered count, its concurrency
rules, subscription retention by callers, or any wider broker behavior.

## Run

On supported x86-64 Linux, install the pinned official toolchain first:

    cargo install --locked --version 0.2.0-alpha.18 cargo-anneal
    cargo anneal setup
    python3 verify.py proof-run

The wrapper requires an untainted selected-unit receipt, exact SHA-256 of the
production input, sandbox containment, and checked kernel replay. It then
copies the inputs and changes only less-than to less-than-or-equal. The
unchanged proof must fail at the MIR return step, not at setup or capture.
The production file is never changed. At delivered=maximum=1, for example,
the correct result is false but the modified code returns true.

The trace text in Proof.lean is checked against Captured.body_0. Optionally
run emit-trace.py to regenerate the trace section when reviewing changes.
Proof scaffold is adapted from the official pinned scalar starter
(Copyright 2026 The Fuchsia Authors, Apache-2.0).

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
