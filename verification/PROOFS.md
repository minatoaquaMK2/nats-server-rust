# Production decision checks

**Status: no accepted formal gate.** The x86-64 Linux cloud host could not create the inner ExecSeal sandbox. [Strict](decisions-strict.json) and [contained-alpha](decisions-alpha.json) runs for all six requests stopped during sandbox setup. Separately, local experiments on the first five inputs produced only tainted receipts. Both inspection profiles rejected all five of those receipts. An unavailable sandbox, rejected receipt or broken tool never counts as a rejected mutant.

| Unit | Exact selected scope | Negative control | Allowed axioms |
|---|---|---|---|
| [Subject](subject) | A single wildcard step on four Boolean flags | A terminal wildcard consumes just one token | propext |
| [Delivery](delivery) | Whether to retain a subscription, for all delivered/max u64 values and either unsubscribe mode | Keep at the positive limit | Quot.sound, propext |
| [Sequence](../crates/nats-rust-jetstream/proof-sequence) | Append sequence step with an optional expected-sequence guard and overflow boundary | Invert the guard; skip a sequence | Quot.sound, propext |
| [MQTT](../crates/nats-rust-transports/proof-mqtt) | One inbound QoS 2 packet-state decision | Stage an already staged publication again | propext |
| [Restore](../crates/nats-rust-jetstream/proof-restore) | Restore admission given two Boolean decisions and a u64 archive length | Allow only one check; accept seven bytes; accept one extra byte | propext |
| [Write timeout](write-timeout) | Boolean eligibility after one deadline, not the socket or cursor | Replace conjunction with disjunction | propext |

The sixth selection did not reach elaboration on either policy. Its separate compiled [truth-table control](write-timeout/truth_table.py) is not a proof and does not count as a Lean mutation result.

For each local pilot we checked the SHA-256 of the production Rust file and Lean specification/proof, matching selected function, exact theorem type, con-ron replay, no sorry declarations and the listed axioms. A pilot is not an independent soundness guarantee. None of these selected units verifies parsing, callers, broker concurrency, disk recovery or end-to-end delivery.

## Reproduce on a host that supports containment

Use the official cargo-anneal 0.2.0-alpha.18 and pinned setup. From repository root, use a fresh output directory for every attempt. Raw logs, artifacts and receipts are local only.

    cargo install --locked --version 0.2.0-alpha.18 cargo-anneal
    cargo anneal setup
    python3 -B verification/anneal.py target/proofs-strict
    python3 -B verification/anneal.py --contained-alpha-profile target/proofs-alpha

Default **strict** inspection admits no experimental Anneal features. Even on a supported host, the current alpha toolchain declares capture_alpha, mir_ast and mir_semantics. This is a separate reason to reject the strict result. The named **contained-alpha** policy admits only these three features during inspection. It is an experimental result, never a production pass. Neither profile disables containment, permits taints, or relaxes the exact statement, source, axiom, kernel replay or mutation checks. The aggregate command exits nonzero unless every selected-unit runner, including its negative controls, passed under the requested policy. Its summary separates a failing gate from the status of an individual production receipt. A future change of scope or proof files requires new evidence.
