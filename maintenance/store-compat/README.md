# NATS Go FileStore compatibility bridge

A standalone Rust utility for a deliberately bounded JetStream FileStore
subset, pinned to nats-server **v2.15.4**. Ordinary Rust startup rejects
raw Go stores. The [Linux broker write profile](WRITE.md) uses this crate's
file encoders for a fresh disk that Go can later open directly. The ordinary
Rust format and the offline commands below remain separate.

The [explicit Linux takeover](DIRECT.md) reads a sealed, operator-approved
test checkpoint in place. It keeps the Go layout for subsequent mutations.
This requires a dedicated non-root UID, a fully stopped previous server and
an independently pinned generation on each open.

For a stopped, single-stream copy use the
[bound Linux handoff and return procedure](native-bridge/README.md#bound-single-stream-handoff).
It stages a fresh destination for a Rust broker with an explicit store ID.
The optional durable path checks a separately recorded name and ACK floor.
The [direct Rust logic tests](test_logic.sh) require no running servers.

## Read a single stream from a stopped Go store

`ReadOnlyFileStore::open` accepts the **base directory passed to Go's `-sd`**.
It validates the whole tree before returning an in-memory view. It has no
append, repair, export or consumer operation. No Go executable, broker,
temporary destination or intermediate JSON is needed by the Rust reader.

```rust
use nats_store_compat::{Error, ReadOnlyFileStore};
use std::path::Path;

fn inspect(stopped_copy: &Path, sequence: u64) -> Result<(), Error> {
    let store = ReadOnlyFileStore::open(stopped_copy)?;
    println!("{} has {} live messages", store.name(), store.messages().len());
    if let Some(msg) = store.get(sequence) {
        println!("{} bytes on {}", msg.payload.len(), msg.subject);
    }
    Ok(())
}
```

Use a trusted, cleanly stopped, quiescent copy with exactly one standalone
stream and an empty `obs/`. See the [strict input profile](FORMAT.md#single-stream-view).
The broader import and rebuild commands below are separate. Ordinary Rust
server startup still refuses an upstream store. The parity case
`interop.reads_go_store` also requires a successful third publish on restart.
This read-only view cannot satisfy that case.

### Reproduce the read-side checks

From the repository root on Linux, using Rust 1.88.0, run the parser and
directory tests without Go. The two filters exclude the legacy export tests.

```sh
manifest=maintenance/store-compat/Cargo.toml
cargo test --locked --manifest-path "$manifest" --lib --test stream_only --test filestore \
  -- --skip rebuilt_copy --skip inconsistent_snapshot
```

For the independent oracle comparison, use Linux amd64 with Python 3.10+
and working `strace`. Supply an unused output directory. The test creates
synthetic stores there, checks the pinned Go binary, captures live stream
info and every retained message, then waits for Go to stop. It compares
Rust's view and verifies the normal Rust broker's refusal. It leaves the
original test stores, per-path manifests, traces and comparison data in
the output directory. No existing store is accepted as an input.

```sh
out=$(mktemp -d)
python3 -B parity/fetch_oracle.py --output "$out/go"
cargo build --locked --bin nats-server --target-dir "$out/build"
cargo build --locked --manifest-path maintenance/store-compat/Cargo.toml \
  --example read_stream --target-dir "$out/build"
python3 -B maintenance/store-compat/tools/read_stream.py --oracle "$out/go" \
  --reader "$out/build/debug/examples/read_stream" \
  --server "$out/build/debug/nats-server" --out "$out/checks"
```

## Import and rebuild

Build on Linux with the release toolchain (Rust 1.88.0).

    cargo build --locked

Decode a stream directory from a **cleanly stopped, quiescent copy**:

    target/debug/nats-store-compat /path/to/backup/jetstream/'$G'/streams/ORDERS

The import command opens source files read-only, validates the full stream
before printing anything, and emits normalized JSON to stdout. This JSON
contains all retained message bodies, headers and metadata. Treat it as
sensitive if the source is sensitive. It is neither the Go server's
JetStream Snapshot API archive nor the Rust server's native persistence.

On Linux the separate export command can rebuild a bounded compatible
stream directory from that JSON. The destination must not exist and its
basename must equal the stream name:

    target/debug/nats-store-compat --export orders.json /separate/stopped/store/jetstream/'$G'/streams/ORDERS

This validates an isolated temporary reconstruction with the reader, then
publishes it with a non-replacing directory rename. It does not modify the
original store. The rebuilt directory uses one newly encoded block rather
than copying original blocks, secure erase padding, or physical layout;
high-water sequence and retained messages are preserved. Keep the original
copy for rollback. Do not invoke this against a running server storage tree.

A separate native-service migration adapter is documented in
[native-bridge/README.md](native-bridge/README.md). It likewise operates only
on new destination stores and has independent end-to-end evidence.

## Verified and excluded

| Operation | Evidence |
| --- | --- |
| Go disk → Rust JSON | All four synthetic Go-generated streams match Go APIs. |
| Rust JSON → new Go disk | Official Go 2.15.4 loaded all four reconstructions. |
| Mutation/no-overwrite | 13 damaged or unsupported Go copies refused, with no partial result or source writes; exports refused existing destination. |
| Post-load | Same retained bytes, headers, times, deleted ranges, stream/consumer counters, ACK and pending counts; retained message ID dedup, next durable pull, append and second Go restart passed. |

The fixtures cover an uncompressed standalone file stream, live headers
and binary body, secure and nonsecure deletes, deleted tail, retained
ACK-pending and redelivered consumer entries, a pristine empty stream, a
purged empty stream, and a multi-block stream with prefix deletion.
There is no claim of 1:1 Rust server data-directory compatibility.

Encrypted/compressed blocks, other index/state versions, TTLs and
schedules, replicas, mirrors and sources, live directory capture and
crash repair are not supported. The writer further restricts the
subset to limits retention with no maximum age, at most 8 MiB of
live block data, and bounded message/deletion counts. It cannot
recover state absent from the original data, such as deleted
payload, subsecond pending timestamps, and transient runtime state.
Consumer o.dat has no upstream checksum; its structural checks
do not authenticate contents. HighwayHash uses public keys in this
format; it detects accidental corruption, not hostile modification.

See [FORMAT.md](FORMAT.md) for the exact format boundary.

## Reproduce

    cargo test --locked
    python3 tools/oracle.py /path/to/official/nats-server target/debug/nats-store-compat
    python3 tools/roundtrip.py /path/to/official/nats-server target/debug/nats-store-compat

The Python tools use the included wire helper and require the pinned official
v2.15.4 Linux amd64 executable. They create fresh temporary fixtures
and bind only loopback. No existing store or external service is touched.
Comparisons fingerprint file identity, mode, modification time, and content, not
access times. The supported input is a quiescent, trusted copy, not an
adversarially mutable live directory.
