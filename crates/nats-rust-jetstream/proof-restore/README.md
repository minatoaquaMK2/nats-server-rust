# Restore admission leaf (Anneal 0.2.0-alpha.18)

`Engine::commit_restore` calls the actual code in `src/restore_gate.rs` before inserting a restored stream into account state. Its inputs are the result of complete archive and advertised-state/config validation, the result of checking that the destination name is absent and its subjects do not overlap, and the staged byte count. The surrounding broker holds the account/broker lock while calling this code and while installing the new state.

The authored specification is independent of the Rust function: admit iff (1) validation passed, (2) the destination is clear, and (3) 8 ≤ received bytes ≤ 16,777,216. The Lean theorem quantifies over both boolean arguments and **all** values of the unsigned 64-bit byte count, for normal return, no divergence and exact result against the captured production Rust MIR. It does not prove the parser, that validation itself is complete, authorization, lock coverage, disk runtime, no-overwrite at operating-system level, or correctness of the Go archive format. The public TCP tests exercise the real commit instruction sequence and storage persistence.

```sh
cargo install --locked --version 0.2.0-alpha.18 cargo-anneal
cargo anneal setup
python3 crates/nats-rust-jetstream/proof-restore/verify.py /tmp/new-restore-gate-proof
```

The default requires a clean, contained receipt and rejects each of three one-line mutations: treating only one gate as sufficient, accepting length 7, or accepting one byte above the maximum. The optional `--contained-alpha-profile` allows only `capture_alpha`, `mir_ast` and `mir_semantics`; both profiles require OS containment, an untainted receipt, exact source and proof correspondence, kernel replay, and no proof holes.

The cloud under test cannot establish the required OS-level containment. The [earlier local diagnostic](diagnostic-summary.json) on these production Rust bytes is tainted: the exact theorem replayed and all three mutations were rejected, but **neither profile passed the assurance gate**. The runner supplied here does not offer an uncontained execution mode. The selected leaf is a scalar check, not a proof of parsing, validation completeness, storage or the transfer protocol.
