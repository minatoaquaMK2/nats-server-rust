# Test record · 2026-12-16

Candidate: native Rust debug build on x86-64 Linux, Rust 1.85.1, Cargo lockfile in the repository. Oracle: pinned official Go release v2.15.4. Executable SHA-256 values and machine-readable counts are in [compatibility.json](compatibility.json); a rebuild in another directory may have a different debug binary hash. The [inventory](../parity/COVERAGE.md) includes baseline verdicts. The CLI was used over loopback, not through a simulated protocol or a Go wrapper.

## Compatibility gates

| Gate | Observed result | Meaning |
|---|---|---|
| Fixed differential baseline | 77 MATCH, 1 DIFFERENT, 5 CANDIDATE_ERROR | **Fails**; 83 comparisons, including explicit incompatibilities |
| Extended differential probes | 54 MATCH | Scoped, separate from baseline; includes all 15 route probes |
| Existing Go store guard | Pass | Rust rejected the Go data and Go reopened it. **Not** interoperability |
| Native workspace | 82 passed, 8 ignored | Ignored tests require the external oracle; run separately |
| Oracle-dependent route, leaf and gateway tests | 8 passed separately | One earlier concurrently launched test saw a connection reset during startup; the fixture now uses kernel-assigned client ports and passed both serial (before change) and parallel (after change) runs |
| Live full-process topology matrix | 12 passed | Three topologies × Go/Go control, both mixed directions, Rust/Rust. Checks queues, request/reply, auto-unsubscribe, monitoring and reconnect |
| [Single-seed route meshes](route-mesh.json) | All 8 three-node assignments and 16 four-node assignments passed | 20 mixed, two all-Go and two all-Rust controls; 4,352 ordered binary payloads total. Three-node tests replaced the seed, four-node tests replaced a spoke. No Raft or message replication |
| Official clients | Pass | nats-py 2.17.0 Core and file-backed durable restart, async-nats 0.53.0 binary/headers/request, KV, watch, objects and forced restart |
| [Transport clients](transport-clients.json) | 8 TLS/WS + 9 MQTT passed | Includes Paho MQTT 2.1.0, verified mTLS and cross-protocol payloads |
| [Separate transport boundary probes](transport-boundaries.json) | 9/15 config acceptance matches; non-clean MQTT differs | Go accepted six configurations not supported by Rust: certificate mapping, mixed TLS/plain, WebSocket headers, compression and separate auth, MQTT separate auth. Go accepted the non-clean session; Rust refused it |
| Harness unit checks | 9 passed with Python -O | The test runner itself rejects incomplete or inconsistent evidence |
| [Seeded replay](replay.json) | 32 matched traces, 16,000 modeled steps on each implementation | Four models, eight seeds; independent verifier compared 64 JSONL traces. Not extra independent test cases |
| Subject refactor regression | 105,740 valid pairs unchanged | Before/after Rust comparison, not independent Go reference evidence |

The six nonmatching baseline cases are **cli.help_options** (the supported option set differs), **interop.reads_go_store**, **interop.writes_go_store**, **interop.reads_go_durable**, **interop.writes_go_durable** (the Rust store is distinct and durable ACK state is not portable), and **replicas.failover** (no replicated JetStream). A passing monitor or INFO subset is not a claim that every upstream field is implemented. An initial discovery discrepancy led to a regression test and a fix: protocol-1 clients now get refreshed account-aware INFO after their first PONG, including any topology changes between registration and CONNECT.

The [four selected Anneal checks](../README.md#verification) are a separate **blocked** gate: hashes of the captured production source files were reconfirmed, but no untainted receipt exists in this environment. The strict production gate also rejects the pinned alpha toolchain’s experimental capture and MIR semantics; an alpha-only evaluation does not lift this restriction. No system, durability or concurrency theorem follows from the per-function checks.

The first mesh staging run also exposed a test-startup race: Go occasionally counted a just-closed readiness socket in STATSZ. Before the single STATSZ sample the extension now requires CONNZ to show exactly the connected client ID. Neither an unexpected client nor an incorrect STATSZ response is ignored. This is a harness revision, not a server fix; the case count is unchanged.

The first b22c1fc9 replay produced 31 matches and one reference-side timeout: Go cumulative ACK seed 42 timed out fetching at step 278. That case was unscored. Repeating that seed five times on each implementation, then rerunning all 32 traces with unchanged parameters, passed. The table reports the complete rerun, not a merged selection of best results.

## Reproduce

Use the [top-level commands](../README.md#verification) for workspace and matrix checks. For additional tests from the project root, use an isolated Python environment with the [transport client requirements](../crates/nats-rust-transports/tests/requirements.txt). The separate official Rust client may need a newer toolchain. All server tests use new temporary files and local processes.

    python3 -m venv .venv
    .venv/bin/pip install -r crates/nats-rust-transports/tests/requirements.txt
    export BIN="$PWD/target/debug/nats-server"
    .venv/bin/python -B verification/clients/official_client.py "$BIN"
    .venv/bin/python -B verification/clients/official_jetstream.py "$BIN"
    cargo build --locked --manifest-path verification/clients/rust-client/Cargo.toml
    .venv/bin/python -B verification/clients/run_async_nats.py "$BIN"
    .venv/bin/python -B crates/nats-rust-transports/tests/client_interop.py --server "$BIN"
    .venv/bin/python -B crates/nats-rust-transports/tests/mqtt_interop.py --server "$BIN"
    .venv/bin/python -B crates/nats-rust-jetstream/tests/official_services.py "$BIN" --kill-after-ack
    .venv/bin/python -B crates/nats-rust-transports/tests/transport_boundaries.py --go "$NATS_GO_ORACLE" --rust "$BIN"
    python3 -B verification/subject/compare_matcher.py verification/subject/baseline.rs .

The [seeded replay](../parity/REPLAY.md) is separate from raw wire and endpoint comparisons. Do not add its step count to the number of independent checks.
