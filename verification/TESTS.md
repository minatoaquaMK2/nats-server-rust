# Test record · 2026-12-16

Candidate: native Rust debug build on x86-64 Linux, Rust 1.85.1, Cargo lockfile in the repository. Oracle: pinned official Go release v2.15.4. Executable SHA-256 values and machine-readable counts are in [compatibility.json](compatibility.json); a rebuild in another directory may have a different debug binary hash. The [inventory](../parity/COVERAGE.md) includes baseline verdicts. The CLI was used over loopback, not through a simulated protocol or a Go wrapper.

## Compatibility gates

| Gate | Observed result | Meaning |
|---|---|---|
| Fixed differential baseline | 78 MATCH, 5 CANDIDATE_ERROR | **Fails**; 83 comparisons, including explicit incompatibilities |
| Extended differential probes | 54 MATCH | Scoped, separate from baseline; includes all 15 route probes |
| Existing Go store guard | Pass | Rust rejected the Go data and Go reopened it. **Not** interoperability |
| Native workspace | 102 passed, 10 ignored | Ignored tests require the external oracle; run separately |
| Oracle-dependent route, leaf and gateway tests | 10 passed separately | One earlier concurrently launched test saw a connection reset during startup; the fixture now uses kernel-assigned client ports and passed both serial (before change) and parallel (after change) runs |
| Live full-process topology matrix | 12 passed | Three topologies × Go/Go control, both mixed directions, Rust/Rust. Checks queues, request/reply, auto-unsubscribe, monitoring and reconnect |
| [Single-seed route meshes](route-mesh.json) | All 8 three-node assignments and 16 four-node assignments passed | 20 mixed, two all-Go and two all-Rust controls; 4,352 ordered binary payloads total. Three-node tests replaced the seed, four-node tests replaced a spoke. No Raft or message replication |
| [Explicit pools, pooled mesh and route CLI](route-summary.json) | 108 assignments passed, 25,408 ordered payload checks | 23 Go controls, 23 Rust-only and 62 mixed. Named accounts, hashed lane and dedicated lane, reconnect and advertisement checks on loopback. Not Raft |
| [Supplementary CLI, config and aliases](../parity/OPTIONS.md) | 65/65 registered CLI names; 68/101 top-level config; 13/13 alias effects | Specific legal examples only, not general option equivalence. 32 unsupported names and one mixed-listener rejection. In the older fixed help parser two no-space long names are not tokenized separately; the registration inventory checks them directly |
| [Separate live options](supplemental.json) | 31/31 projected effects | HTTPS, advertised listener names/ports, logging, rotation and UDP syslog. [Method](../parity/LIVE_OPTIONS.md). Linux own-child signals, failed reload, live session retention, LDM, reopen and log redaction also have [four native process tests](../tests/cli_operations.rs) |
| [Native pprof](profile.json) and [advisories](lifecycle.json) | CPU samples decoded independently; Go/Rust account-scoped events matched | Non-stripped x86-64 Linux candidate. Real published traffic, not a performance benchmark. Selected CONNECT and DISCONNECT fields plus tenant isolation, not the whole event API |
| [Monitoring schema](../parity/MONITOR_RESULT.md) | 4/13 identical, 7 different JSON shapes, 2 response differences | Additional endpoints and shape checks. The 10/10 baseline monitoring projections cannot establish field coverage |
| [Offline migration](../maintenance/store-compat/native-bridge/RESULTS.md) | 6 separate converter tests; real Go → Rust → Go process fixture passed | New directories, quiescent inputs, four streams into Rust and five into Go. Direct store reuse remains unsupported. The separate [public snapshot API](../parity/SNAPSHOT.md) still fails all three candidate paths with 503 |
| Official clients | Pass | nats-py 2.17.0 Core and file-backed durable restart, async-nats 0.53.0 binary/headers/request, KV, watch, objects and forced restart |
| [Transport clients](transport-clients.json) | 8 TLS/WS + 9 MQTT passed three rounds per implementation, plus [14 persistent session comparisons](mqtt-persistent.json) | Includes Paho MQTT 2.1.0, verified mTLS and cross-protocol payloads |
| [Separate transport boundary probes](transport-boundaries.json) | 9/15 config acceptance matches; non-clean CONNECT matches | Go accepted six configurations not supported by Rust: certificate mapping, mixed TLS/plain, WebSocket headers, compression and separate auth, MQTT separate auth. Both accepted the non-clean session. The storage and policy limits differ |
| Harness unit checks | 9 passed with Python -O | The test runner itself rejects incomplete or inconsistent evidence |
| [Seeded replay](replay.json) | 32 matched traces, 16,000 modeled steps on each implementation | Four models, eight seeds; independent verifier compared 64 JSONL traces. Not extra independent test cases |
| Subject refactor regression | 105,740 valid pairs unchanged | Before/after Rust comparison, not independent Go reference evidence |

The five nonmatching baseline cases are **interop.reads_go_store**, **interop.writes_go_store**, **interop.reads_go_durable**, **interop.writes_go_durable** (the Rust store is distinct and durable ACK state is not portable), and **replicas.failover** (no replicated JetStream). A passing monitor or INFO subset is not a claim that every upstream field is implemented. An initial discovery discrepancy led to a regression test and a fix: protocol-1 clients now get refreshed account-aware INFO after their first PONG, including any topology changes between registration and CONNECT.

The [four selected Anneal checks](../README.md#verification) are a separate **blocked** gate: hashes of the captured production source files were reconfirmed, but no untainted receipt exists in this environment. The strict production gate also rejects the pinned alpha toolchain’s experimental capture and MIR semantics; an alpha-only evaluation does not lift this restriction. No system, durability or concurrency theorem follows from the per-function checks.

The first mesh staging run also exposed a test-startup race: Go occasionally counted a just-closed readiness socket in STATSZ. Before the single STATSZ sample the extension now requires CONNZ to show exactly the connected client ID. Neither an unexpected client nor an incorrect STATSZ response is ignored. This is a harness revision, not a server fix; the case count is unchanged.

A prior b22c1fc9 replay produced 31 matches and one reference-side timeout: Go cumulative ACK seed 42 timed out fetching at step 278. That case was unscored. Repeating that seed five times on each implementation, then rerunning all 32 traces with unchanged parameters, passed. The current table reports a fresh complete cbe49225 run, not a merged selection of best results.

One additional monitoring run was unscored for leafz: during setup the Go server replied 404 No Messages to an immediate pull. The table uses the complete unchanged rerun (also matching the independent initial result), not a cherry-picked path.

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


## Separate checks for this checkpoint

The additional [option fixtures](../parity/OPTION_SURFACE.md), [schema probes](../parity/MONITOR_SHAPE.md), [public snapshot probes](../parity/SNAPSHOT.md) and [local MQTT resume tests](../crates/nats-rust-transports/MQTT-PERSISTENT.md) have their own commands. Their counts overlap other surfaces. Do not add them to the 137 fixed comparisons. A report is not a clean gate when it includes errors. For a non-stripped Linux x86-64 build:

    python3 -B parity/lifecycle.py --go "$NATS_GO_ORACLE" --rust "$BIN"
    python3 -B parity/profile_cpu.py --pprof "$(go env GOTOOLDIR)/pprof" --rust "$BIN"
    cargo test --locked --manifest-path maintenance/store-compat/Cargo.toml
    cargo build --locked --manifest-path maintenance/store-compat/native-bridge/Cargo.toml
    python3 -B maintenance/store-compat/tools/migrate_services.py "$NATS_GO_ORACLE" "$BIN" \
      maintenance/store-compat/native-bridge/target/debug/nats-native-store-bridge

The profile probe needs Python 3.11+ and the standard Go pprof reader, which may also be built from cmd/pprof. The server itself neither links Go nor invokes the Go command. For pooled and unpooled link coverage see [route tests](../crates/nats-rust-routes/README.md).
