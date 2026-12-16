# Single-step inbound MQTT QoS 2 decision

**No clean receipt was obtained in the development environment.** See
[RESULTS.md](RESULTS.md) for the failed strict run, a separate tainted
diagnostic, and the size of the claim.

The request compiles [the actual Rust module](../src/mqtt/decision.rs) as
its own crate root and selects only `inbound_qos2_step`. This same file is
compiled as a module by [the MQTT transport](../src/mqtt.rs), where
`Flow::stage` and `Flow::release` call that function. No replacement
implementation is generated for the proof.

## Claim

For **one packet ID in one clean session**, the first argument says whether
a message is already staged. The second distinguishes PUBLISH (false) from
PUBREL (true). Each possible pair must terminate and give exactly this code:

| Staged? | Event | Code | Decision, not a statement that I/O occurred |
| --- | --- | ---: | --- |
| No | PUBLISH | 1 | Stage message and respond PUBREC |
| Yes | PUBLISH | 2 | Repeat PUBREC without staging again |
| Yes | PUBREL | 3 | Deliver staged message and respond PUBCOMP |
| No | PUBREL | 4 | Respond PUBCOMP without delivering |

`Spec.lean` specifies the action table independently. It requires that
every admitted execution return that action code, that divergence is
impossible, and that a returning behavior actually exists. `Proof.lean`
covers all valid argument shapes, evaluates captured MIR on the four
cases, and uses Anneal's weakest-precondition rules to derive the claim.
The evaluation fuel is for proving this small terminating computation,
not a bound on an MQTT session.

The theorem does **not** establish correctness of flag construction,
packet parsing, id management, data storage, action execution, retries,
failure recovery, interleavings, or exactly-once end-to-end delivery.
It is not an equivalence check against Go or a correspondence proof for
a shipped executable. Four required constant initializer bodies are not
independently selected for verification.

## Reproduce

Use the pinned cargo-anneal 0.2.0-alpha.18 with its matching, already
configured toolchain on Linux x86-64. A supported OS elaboration sandbox
is required. From this folder, choose a fresh output path for each run:

```sh
# Strict inspection policy. Rejects all experimental features.
python3 verify.py proof-run

# Optional, explicit alpha profile. Never admits tainted elaboration.
python3 verify.py --contained-alpha-profile proof-run-alpha
```

Use `--tool /path/to/cargo-anneal` if needed. The alpha tool currently
uses three experimental features: `capture_alpha`, `mir_ast`, and
`mir_semantics`. The default strict inspection policy rejects them, even
if sandboxing is available. Only the second command explicitly admits
these three identifiers. Neither command turns off OS containment or
admits tainted receipts. Both require the source and Lean input hashes,
exact statement, zero sorry declarations, no axiom other than propext,
and con-ron kernel replay.

After those gates pass, the runner changes **only a copy** of the Rust file:
a PUBLISH with an already staged message incorrectly returns 1 instead of
2. The unmodified Lean proof must fail specifically in `case true.false`.
Infrastructure errors and unrelated proof failures do not count. The
runner does not silently fall back to the diagnostic mode.

Proof scaffolding follows the pinned cargo-anneal scalar starter,
Copyright 2026 The Fuchsia Authors, used under Apache-2.0.
