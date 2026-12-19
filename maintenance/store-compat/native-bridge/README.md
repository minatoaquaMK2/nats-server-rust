# Offline Go and native Rust JetStream store bridge

The bridge copies a stopped default-account checkpoint into a **new**
store. It has a dedicated lockfile and uses the same JetStream engine as
the server. It cannot migrate a live directory or upgrade files in place.

## Bound single-stream handoff

Use this experimental Linux path only with **disposable, trusted, stopped
copies**. Keep every source and destination separate. A readable directory,
a valid Go index and an advisory Rust lock give no assurance that the Go
writer has stopped. Go v2.15.4 writes indexes periodically while running
and does not honor the Rust lease. Stop and fence the writer independently
before making a copy. Do not auto-restart the old service. Keep a single
authoritative branch. Running two copies can produce irreconcilable histories.

Build the ordinary server and the separate bridge with the locked Rust
1.88.0 toolchain. These commands run from the repository root. Server
startup never launches Go or the conversion utility.

    export CARGO_TARGET_DIR="$PWD/target/handoff"
    cargo build --locked --release --bin nats-server
    cargo build --locked --release --manifest-path maintenance/store-compat/native-bridge/Cargo.toml
    server="$CARGO_TARGET_DIR/release/nats-server"
    bridge="$CARGO_TARGET_DIR/release/nats-native-store-bridge"

Set $source to the **base** of the stopped Go copy passed as -sd. Set
$target to a new, absent sibling of $source. Use a private parent on a
durable local filesystem that supports locking, directory sync and Linux
RENAME_NOREPLACE. The command reads only the copy, validates it and emits
a new public store ID after publishing the complete destination. Record
that ID separately from the store and supply it on every restart.

    id=$("$bridge" handoff --stopped-copy "$source" "$target") || exit 1
    printf '%s\n' "$id"

For a single durable, replace the first command above with the following
form. C and 1 are example values. Obtain the name and ACK floor independently
from the quiesced source before shutdown. Do not infer them from o.dat.

    id=$("$bridge" handoff --stopped-copy --durable C --ack-floor 1 \
      "$source" "$target") || exit 1

Create a separate receiver.conf outside both stores. Use the absolute
target path and the real ID printed by the successful command. The
following values are examples.

    host: "127.0.0.1"
    port: 4222
    jetstream {
        store_dir: "/private/lab/new-rust"
        rust_handoff_id: "abcd1234567890123456789012345678"
    }

Run the Rust server with the same configuration on every start.

    "$server" -c receiver.conf -t
    "$server" -c receiver.conf

- Only the [strict stopped-store profile](../FORMAT.md#single-stream-view)
  in the global account is supported. The stream must have a nonempty
  contiguous history starting at sequence 1. There must be no deletions,
  tombstones or erased records. Limits are 128 MiB of input, 200,000
  records, 8 MiB of live stream data and a 64 MiB native JSON image.
- The optional pull durable must use the default deliver-all, unfiltered
  explicit-ACK policy. A nonzero consumer and stream ACK floor must match
  both delivered counters and the supplied value. Later **undelivered**
  messages are allowed. Pending ACKs, redeliveries and custom options
  are refused. The v2 consumer state has no independent checksum.
- rust_handoff_id is a Rust-specific configuration field. Keep it in
  the same JetStream block as store_dir. Duplicate fields in a map,
  including overrides from included files, and command-line -sd or -js
  overrides are refused for a bound configuration. Only standalone
  global-account JetStream is supported. Cluster, MQTT and additional
  account configurations are refused. A configuration test with -t
  validates the fields without opening or provisioning a destination.
  It cannot establish disk health.
- The bound store holds an exclusive root lease against other Rust opens.
  Both .nats-handoff and the checked image in
  jetstream-rust/$G/handoff-v1/state.bin must match the ID. Directories
  use 0700, files 0600 and one link. Missing data, mixed namespaces,
  mismatched IDs or failed integrity checks cause startup to fail. The
  ID identifies a lineage. It cannot detect deliberate edits, cloned
  copies or rollback of an entire consistent store to an earlier version.
- A file-stream commit syncs state.new, replaces state.bin and syncs the
  directory before the broker acknowledges it. Only state.bin is committed.
  Retry an ambiguous publish with the same Nats-Msg-Id within the stream
  deduplication window. The bounded profile uses two minutes.
- Publication syncs the staged tree, renames it without overwriting and
  syncs the target parent. A crash before publication may leave a private
  staging directory. A crash after rename or a failed parent sync can
  leave a visible target without a receipt on stdout. Stop and inspect any
  such target offline. Do not promote temporary files or retry over it.

### Returning to Go

After stopping and fencing Rust, use a stopped copy of the bound store,
its recorded ID and a new absent Go destination. No branch is merged and
no original file is updated. Resuming the original Go copy would lose the
Rust writes. Recheck the current stream and durable profile before switching.
Native operations such as deleting messages can make a later handback
ineligible. A refused conversion publishes no new store.

    "$bridge" handback --stopped-copy --handoff-id "$id" "$rust_copy" "$new_go"

The receiver can now use $new_go as its -sd. Keep the former writer
offline. Ordinary Rust and Go stores still fail the four same-directory
interop cases. This workflow and the public SNAPSHOT/RESTORE API are
separate from those cases.

### Reproduce handoff checks

From the repository root on Linux, with dependencies cached, run the
direct parser, guard, engine and publication tests. These use synthetic
bytes and subprocess exit points. No Go binary or listening socket is needed.

    ./maintenance/store-compat/test_logic.sh

For real Go v2.15.4 and Rust processes use Linux x86-64, Python 3.10+
and working strace. Supply the pinned test oracle and a fresh output path.
The harness creates its own stopped data under the output path and records
source manifests, process diagnostics and commit traces. It never accepts
a pre-existing data store as input.

    python3 -B maintenance/store-compat/tools/handoff.py \
      --oracle "$NATS_GO_ORACLE" --server "$server" --bridge "$bridge" \
      --out "$CARGO_TARGET_DIR/handoff-run-1"

## Ordinary offline conversion

The original go-to-native and native-to-go modes use the ordinary Rust
checkpoint format. They have a broader input profile and no bound ID.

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
store directory. Keep the original checkpoint offline. Reopening it discards
any later writes. Standard native startup still rejects raw Go directories
and can only load its own format.

The command validates source formats and configuration, stages and verifies
all converted streams in an isolated temporary directory, syncs the files
and directories, and publishes the new whole store via a non-replacing
Linux rename. A pre-existing destination, or a destination inside the
source backing tree, is refused. The original source is opened read-only;
native data additionally requires a shared read-only lock. The native
Engine does not open the input itself, because its normal loader opens a
write-capable lock file. It is invoked only on owned temporary copies.

### Ordinary conversion profile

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

### Ordinary conversion acceptance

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
