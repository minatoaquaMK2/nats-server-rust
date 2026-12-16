# Offline Go and native Rust JetStream store bridge

This standalone utility copies a deliberately limited default-account
JetStream checkpoint into a **new** store of the other implementation.
It does not modify either server's normal startup, upgrade a directory
in place, run a live export API, or change the Rust startup guard.

## Build and run

The crate uses the actual native Engine crate as a path dependency. In this tree it resolves to ../../../crates/nats-rust-jetstream.
The tool is **not** a dependency of the server; it has a separate Cargo lockfile.
The native schema is native-rust-jetstream-1. The tested Engine sources are
from the native checkpoint 720710381081f18a58d8c8b594b9e0c7506bdb4f.

From this directory:

    cargo build --locked

**First stop the source, then make a quiescent filesystem copy.** Point
the command only at that copy. The mandatory --stopped-copy argument
is an operator attestation, not a way to snapshot a running Go server.

    target/debug/nats-native-store-bridge go-to-native --stopped-copy \
      "/read-only-copy/jetstream/\$G/streams" /new-native-store

    target/debug/nats-native-store-bridge native-to-go --stopped-copy \
      /read-only-native-copy /new-go-store

Use the completed fresh directory as the **receiving** process's explicit
store directory. Keep the source unchanged for rollback. Standard native
startup still rejects raw Go directories and can only load its own format.

The command validates source formats and configuration, stages and verifies
all converted streams in an isolated temporary directory, syncs the files
and directories, and publishes the new whole store via a non-replacing
Linux rename. A pre-existing destination, or a destination inside the
source backing tree, is refused. The original source is opened read-only;
native data additionally requires a shared read-only lock. The native
Engine does not open the input itself, because its normal loader opens a
write-capable lock file. It is invoked only on owned temporary copies.

## Supported shape

- Standalone, default account only, unencrypted and uncompressed file stores.
- Limits retention, no age-based expiry, TTLs, scheduling, mirrors, or
  transforms; at most 32 streams and 32 MiB live data in the migrated
  account, 128 MiB total source Go bytes, 8 MiB live data per stream in the rebuilt Go direction.
- File-backed, durable, unfiltered, explicit-ACK pull consumers with
  deliver-all semantics and no inactivity expiry or special delivery
  policy. Original delivery sequence, stream/consumer ACK floors, pending
  entries and their redelivery counts are converted if representable.
- Consumer timer precision follows the Go disk format: when exporting,
  deadlines are converted to a representable delivery time at whole-second
  precision. Historical last-active times not persisted by Go, waiting
  pulls, flow-control state, and transient server state are not migrated.
- Stream/consumer configuration fields unsupported by the native Engine,
  invalid native images, pending references to absent messages, unrepresentable
  nonpending redelivery state, and native dedup history that cannot be
  reconstructed from Go-retained messages are rejected.
- Go-side byte/format bounds and checksum limitations are detailed in
  ../FORMAT.md. No promise is made about crash recovery, live backups,
  clustered topologies, arbitrary storage versions, or direct compatibility
  between the two native data directories.

## End-to-end acceptance

From the parent maintenance/store-compat directory:

    python3 tools/migrate_services.py /path/to/pinned/go/nats-server \
      /path/to/native/nats-server native-bridge/target/debug/nats-native-store-bridge

The harness checks the official Go executable hash, freezes a copy of the
native executable, and uses only synthetic data, temporary directories and
loopback. Neither receiving service is the staging engine; both are actual
server processes. It checks source/staging/no-overwrite behavior, both
receivers' restart behavior, and full retained message bytes and timestamps.
The historical direct raw-store startup compatibility case is **not**
counted as passed: it must stay refused.
