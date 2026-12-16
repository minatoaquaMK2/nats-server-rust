# Results for the isolated MQTT decision

**Strict status: BLOCKED. No untainted proof or acceptance claim.**

Run on 2026-12-16 UTC, using cargo-anneal 0.2.0-alpha.18 and its pinned
cache. Source: `src/mqtt/decision.rs` (SHA-256
`60251a54c6a4a8ef962d36363992918b51e04f7824322763cd0e07dfa65341cd`).
Its bytes matched the transport module in the server tree. The request
was for one selected function, not the complete crate. Rust edition
2021, x86_64-unknown-linux-gnu, experimental pointer-free MIR semantics.

| Check | Result |
| --- | --- |
| Strict cargo-anneal verify | Exit 2, tool_failed, sandbox phase. Bubblewrap could not create the route socket; required Landlock support unavailable. No theorem result. |
| Strict verification runner and contained-alpha runner | Both stop at that sandbox gate. Neither executes an automatic fallback or counts an infrastructure error as a rejected mutant. |
| Separate local **tainted** pilot | Exit 0, tainted_selected_unit_verified, unsandboxed_elaboration. The diagnostic reports Proof.verify : Expected.claim, exact type, 2,037 declarations replayed by con-ron, 0 sorry, propext only. |
| Separate local **tainted** mutation | Exit 1, proof_failed during audit. Lean rejected the duplicate-PUBLISH branch in case true.false. |
| Inspect tainted pilot under strict policy | Exit 1: rejected for taint, missing OS containment and the three alpha feature IDs. |
| Inspect same pilot under contained-alpha policy | Exit 1: still rejected for taint and missing OS containment. |

The diagnostic took the tool's local unsandboxed elaboration option on
these authored inputs; it cannot establish soundness. A future contained
alpha replay can provide stronger evidence **only** for the scope in
[README.md](README.md). Do not infer a proof of the complete inbound
state machine, NATS interoperability, or end-to-end QoS 2.
