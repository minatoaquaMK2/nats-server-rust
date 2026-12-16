# NATS Go FileStore compatibility bridge

A standalone Rust utility for a deliberately bounded JetStream FileStore
subset, pinned to nats-server **v2.15.4**. It does not modify or replace the
Rust server's native store, startup guard, or snapshot implementation.

## Import and rebuild

Build on Linux with Rust 1.85 or later:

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
