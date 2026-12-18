# Native Rust NATS server

Independent, **partial** implementation targeting [nats-io/nats-server v2.15.4](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87) (peeled source commit `0045630c9d65e23d6173642b071d4c5d78d0de87`). Apache-2.0; see [NOTICE](NOTICE). The broker is Rust, not a Go sidecar, FFI binding, protocol forwarder, or fork of a Go binary. The reference executable is needed only for differential tests. This is **not a drop-in or production replacement**.

**[Three local JetStream voters on Linux](distribution/clustered/README.md)**. The ordinary CLI accepts a closed three-node IPv4 loopback configuration with `nats-server -c`. Core serves clients while the group forms. JetStream requires a live Raft majority. This bounded profile supports a subset of R3 file streams on one trusted host.

**[Standalone Direct Get MultiLast](verification/direct-get-multilast/README.md)**: read the newest retained message per matching concrete subject with deduplication, a fixed ceiling for continuation, and repeatable real-client regression cases.

**[Direct Get by stored timestamp](verification/direct-get-start-time/README.md)**: apply an inclusive RFC 3339 cutoff to a single lookup or a bounded wildcard page, keeping the same read-only continuation.

**[Standalone sequential Direct Get batches](verification/direct-get-batch/README.md)**: read a bounded filtered page at an inclusive sequence, with ordered payloads and explicit continuation. No consumer position changes.

**[Standalone bounded pull request status](verification/pull-request-limits/README.md)**: exceeding configured batch, expiry or byte maxima now returns the precise upstream 409 limit status. Ordinary allowed pulls and byte residues are unchanged.

**[Last-per-subject initial positions](verification/last-per-subject/README.md)**: initial stream positions precede the first selected record without treating skipped history as delivered. The normal live order and ACK behavior are preserved.

**[Standalone original-speed JetStream replay](verification/replay-original/README.md)**: historical push and pull respect stored message gaps without blocking the broker. Unread history resumes after an orderly restart or a native archive restore.

**[Portable ReplayOriginal archives](verification/portable-replay/README.md)**: supported pull durables preserve replay history and ACK progress through public Go↔Rust archive transfers.

**[Standalone pull byte-budget completion](verification/pull-byte-budget/README.md)**: a counted pull sends a terminal status with its exact remaining bytes after its final data frame. Exact byte exhaustion remains silent.

**[Settled AckAll confirmations](verification/cumulative-ack-sync/README.md)**: two readers sharing a pull consumer can each confirm their real deliveries even if one earlier delivery is already cumulatively settled. No second state transition.

**[Standalone time-based consumer start](verification/consumer-start-time/README.md)**: nanosecond-inclusive initial cursor, ordinary push/pull, filtered retained history and verified durable follow-up.

**[Standalone consumer BackOff](verification/consumer-backoff/README.md)**: delivery-dependent timeout schedules with tail reuse, ordinary ACK progress and durable retry continuity. Includes verified native archive and explicit portability limits.

**[Portable BackOff archives](verification/portable-backoff/README.md)**: supported positive schedules now cross the public Go↔Rust backup and restore path without restarting the in-flight retry clock.

**[Pull consumer inactivity](verification/consumer-inactivity/README.md)**: respects the pending ACK window and starts idle grace again after ordinary ACKs and timed-out pulls.

**[Rebuilt JetStream API-level check](verification/api-level-recovered/README.md)** · [Rebuilt Consumer PAUSE](verification/consumer-pause-recovered/README.md). These are freshly tested source increments after the cloud reset; previous evidence remains historical.

**[WebSocket and MQTT listener authorization](verification/listener-auth/README.md)**: optional listener credentials, guest identities and connection-type filters. Includes a combined compression, snapshot and named-account delivery test. [Configuration examples and limits](crates/nats-rust-transports/LISTENER-AUTH.md).

**[Client write deadlines](verification/deadline/README.md)**: the default is to close on timeout. An explicit retry policy resumes only the unaccepted suffix after partial progress and closes on a stalled attempt.

**[Client CONNECT limits and server properties](verification/config-behavior/README.md)**: a separate byte budget for CONNECT, reloadable tags and metadata in monitoring and SYS advisories, and tag-based filtering on supported system requests.

**[Public stream backup and restore](parity/SNAPSHOT-TRANSFER.md)** · [tests and limitations](verification/snapshot-durable/README.md): standalone file-stream subset with optional portable explicit-ACK pull durables and one designated same-account receiver. No direct store import. The [earlier same-connection revision](verification/snapshot/README.md) predates this durable support.

**[Route and WebSocket integration](verification/routes-ws/README.md)**: CLI clusters now use three shared routes by default unless legacy mode is negotiated. [Route contract and tests](crates/nats-rust-routes/README.md) · [opt-in WebSocket compression and response fields](crates/nats-rust-transports/WS-EXTENSIONS.md). These features do not add clustered JetStream or enable external inter-server links.

**Standalone monitoring update**: [current scope and reproduction](verification/monitor/README.md) · [11/13 sampled field shapes](parity/MONITOR_INCREMENT.md) · [13 separate behavior checks](verification/monitor/behavior.json). This historical checkpoint reported two schema differences and five baseline failures. Prior results below identify the earlier CLI checkpoint.

## Try it locally

The server package requires **Rust 1.88 or newer**, Cargo, a C compiler and build tools for AWS-LC. The default Linux CLI links the pinned OpenRaft backend. The same Rust minimum applies to the embedded Tokio API and standalone-only builds with `--no-default-features`. See the [Rust 1.88.0 build check](verification/VALIDATION.md#minimum-rust-version).

Use an isolated test machine and a fresh data directory. The sample listens on loopback, with **no authentication**. Upstream-style CLI defaults can bind all interfaces. Do not expose the HTTP monitoring listener, which is unauthenticated.

```sh
cargo build --locked
cargo test --locked --workspace
cargo run --locked --example embedded
target/debug/nats-server -t -c examples/local.conf
target/debug/nats-server -c examples/local.conf
```

In another terminal:

```sh
curl -fsS http://127.0.0.1:8222/healthz
curl -fsS http://127.0.0.1:8222/varz
# Optional, using an installed nats CLI:
nats --server nats://127.0.0.1:4222 sub 'events.>'
# In another terminal once subscribed:
nats --server nats://127.0.0.1:4222 pub events.example hello
```

For Core only: `target/debug/nats-server -a 127.0.0.1 -p 4222`. See `--help` for the implemented flags. On Unix the CLI handles SIGHUP for reloadable changes and SIGINT/SIGTERM for shutdown. A rejected reload leaves the existing configuration in force. See [examples/embedded.rs](examples/embedded.rs) for a self-contained client/server round trip using `Server::start(Options::localhost())` with ephemeral ports, reporting and shutdown; embedding does not install process signal handlers.

## Operational options

On Linux, `--signal reload=<PID>` or `-sl reopen=<pidfile>` address exactly one other instance of this executable via a pidfd. There is no global process lookup or wildcard selection. `ldm` enters lame-duck mode: existing protocol-1 clients receive an INFO update and connections drain. `-t -c current.conf --test_reload next.conf` compares the two configurations without starting a listener. A restart-required change exits with code 3. The supported changes are a subset of upstream.

Tracing is disabled by default. `-V` and `-VV` expose application message data in the selected logs. CONNECT, INFO and recognized credential-bearing headers are masked, but arbitrary payloads and ordinary headers can contain private content. Use only controlled traffic and restrictive log permissions. Native CPU profiling (`--profile`, Linux x86-64 only) binds to loopback and returns sampled, gzipped pprof protobufs under `/debug/pprof/profile?seconds=3`. It does not fabricate Go heap, block or goroutine data.

## Scope and boundaries

| Area | Implemented paths | Important limits |
|---|---|---|
| Core | INFO/CONNECT, PING/PONG, SUB/UNSUB, PUB/HPUB, binary payloads, wildcard subjects, queue groups, no responders, echo, delivery caps | Shared broker lock and subscription scans; no upstream scale, timing or performance guarantee |
| Configuration and auth | Native config parser, [CLI validation and alias checks](parity/OPTIONS.md), selected hot reload, token/user, bcrypt, NKey challenge, accounts, permissions and selected import/export behavior | Not all combinations, platforms or config fields. No operator/JWT or resolver parity |
| JetStream | Standalone memory/file streams, consumers, retention, acknowledgements, selected KV/object operations and restart recovery | No Raft, quorum, distributed failover or direct upstream file-store compatibility. Explicit offline conversion is a separate utility. Snapshot writes are synchronous. Local mirror/transform support covers selected cases only |
| Transports | TLS, mTLS, WebSocket, WSS, opt-in permessage-deflate and custom response fields, MQTT 3.1.1, QoS 0/1/2 and retained messages | [Bounded local MQTT session resumption](crates/nats-rust-transports/MQTT-PERSISTENT.md). No distributed session state or complete upstream transport options |
| Topology | TCP routes with [single-seed discovery](verification/route-mesh.json), leaf and gateway paths exercised with real Go peers | **Trusted loopback only**. CLI default is a 3-lane pool; unequal-width and legacy negotiation, one seed per pooled dialer. No route compression or live pool resize. Leaf or reciprocal gateway pair: one link topology, global account only. No TLS or auth on these inter-server links. No simultaneous topologies. Replicated JetStream requires the separate [local three-voter configuration](distribution/clustered/README.md) |
| Observability | HTTP/HTTPS monitoring, logging, native CPU sampling, selected system requests and connection advisories | Incomplete [schemas](parity/MONITOR_INCREMENT.md), event and logging coverage. No Go runtime emulation |

**Loopback routing:** an explicitly configured seed can announce additional route endpoints on the same numeric loopback IP and unprivileged ports. These are trusted development links only. Traffic between two spokes survives seed replacement because they establish a direct connection. This is not replicated message storage or JetStream leader failover. See the [protocol boundaries](crates/nats-rust-routes/README.md).

**Storage:** use only a new dedicated `-sd` root or the same directory previously used by this Rust implementation. Files use a distinct `jetstream-rust/<account>/rust-jetstream-v1` namespace. The startup guard rejects recognized populated Go stores rather than serving an apparently empty broker. It is not a universal format detector or a migration tool. Never point either implementation at the other's live data. A passing Rust-to-Rust restart or refusal check does not establish cross-engine compatibility. Keep independent backups.

A [separate offline tool](maintenance/store-compat/native-bridge/README.md) accepts **only a stopped, copied source and a fresh destination**. It supports a small default-account file-store subset; it does not run during normal startup. [Acceptance](maintenance/store-compat/native-bridge/RESULTS.md) exercised real Go → new Rust directory → new Go directory, including durable acknowledgements, restarts and Rust-origin data. This bridge is not a live backup mechanism. The standalone broker exposes a [separately verified subset of public stream SNAPSHOT/RESTORE](parity/SNAPSHOT-TRANSFER.md); it does not open another engine's data directory.

The server rejects unsupported configuration in the validated paths; some API behavior or options remain incomplete. Test your own application before relying on any particular behavior. No global compatibility percentage follows from the tests.

## Verification

Use the [repeatable validation entrypoint](verification/VALIDATION.md) for fresh quick, differential, client, and archive checks. Prior receipts are not test inputs.

The [2026-12-16 test record](verification/TESTS.md) identifies the tested build, remaining failures and reproduction steps. The baseline returned **78/83 matches**, with four cross-engine store failures and unsupported three-replica failover. The independent extension returned **54/54 matches**. These comparisons cover selected behaviors only; the overall compatibility gate remains **red**.


- [Compatibility summary](verification/compatibility.json): hashes and observed differences for the **specific executable** tested here. The [baseline](parity/README.md) and [additional probes](parity/EXTENDED.md) stay separate. The separate [CLI and configuration report](parity/OPTIONS.md) and [monitoring shape differences](parity/MONITOR_RESULT.md) are not extra baseline cases. The inventory in [COVERAGE](parity/COVERAGE.md) maps source areas, not proof coverage.
- [Independent official-client runners](verification/clients/README.md), [transport tests](crates/nats-rust-transports/README.md) and [service tests](crates/nats-rust-jetstream/tests/official_services.py) exercise actual server processes. The official async-nats client has a separate lockfile and may need newer Rust than the server.
- [Subject decision](verification/subject), [subscription lifetime](verification/delivery), [stream sequence step](crates/nats-rust-jetstream/proof-sequence), [inbound MQTT QoS 2](crates/nats-rust-transports/proof-mqtt) and [restore admission](crates/nats-rust-jetstream/proof-restore): source-only Google Anneal requests, Lean specifications, proofs and strict runners. The cloud's inner ExecSeal sandbox was unavailable. The observed local replay was **TAINTED**, not a clean proof receipt or release gate. These are specific production decision functions, not a proof of caller behavior, persistence, distributed safety or full server equivalence. See each directory for scope, toolchain and reproduction. The [strict and contained-alpha inspection policies](verification/PROOFS.md) are separate; neither accepts uncontained evidence.

Run on Linux with Python 3.10+, OpenSSL CLI, and an independently pinned reference. The download step checks the release and binary digests; see [offline installation](parity/README.md) if supplying the upstream archive. Use an unused report directory for every run. The matrix intentionally exits nonzero while differences remain.

```sh
(cd parity && python3 -B -O -m unittest -v test_harness && python3 fetch_oracle.py)
export NATS_GO_ORACLE="$PWD/parity/oracle/nats-server"
cargo test --locked -p nats-rust-routes --test mixed -- --ignored --test-threads=1
python3 -B crates/nats-rust-routes/tests/live_servers.py --parity parity \
  --go "$NATS_GO_ORACLE" --rust target/debug/nats-server --topology all
python3 -B crates/nats-rust-routes/tests/mesh.py --parity parity \
  --go "$NATS_GO_ORACLE" --rust target/debug/nats-server
python3 -B crates/nats-rust-routes/tests/mesh.py --parity parity \
  --go "$NATS_GO_ORACLE" --rust target/debug/nats-server --all-four
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" \
  --rust target/debug/nats-server --out target/compat-run-1
```

The in-tree `crates/nats-conf/tools/oracle.go` is an optional separate parser-comparison tool, not a runtime or build dependency. No binaries, generated credentials, test stores, toolchains or raw proof diagnostics are included.
