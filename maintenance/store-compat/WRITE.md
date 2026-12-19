# One-way Go FileStore writes on Linux

The Rust broker can create a **new test disk** in the standalone FileStore
layout used by Go nats-server v2.15.4. Use the regular Rust binary with this
configuration, publish over NATS, then fully stop Rust before starting Go.
The writer has no Go runtime dependency. A transfer requires no shutdown
callback, conversion command, bridge binary or second data directory.

## Start with a disposable directory

Use a local Linux filesystem with directory sync and `renameat2` support for
`RENAME_NOREPLACE` and `RENAME_EXCHANGE`. Use a private, trusted parent owned
by the effective UID with mode `0700`. Every ancestor must be a real directory.
Run the following from a shell in an isolated test environment with unused
loopback ports. Set `RUST_SERVER` and `GO_ORACLE` to absolute executable paths.
The Go binary is used only as the test reader.

```sh
lab=$(mktemp -d)
cat > "$lab/writer.conf" <<EOF
jetstream {
    store_dir: "$lab/store"
    rust_go_filestore: "create"
}
EOF
"$RUST_SERVER" -t -c "$lab/writer.conf"
"$RUST_SERVER" -a 127.0.0.1 -p 14222 -c "$lab/writer.conf"
```

In another terminal use a NATS client to create the file stream `CASE` with
`subjects=["events.>"]`, then publish to `events.a` and `events.b`. Wait for
the PubAcks. Terminate Rust and wait for its process to exit. In the first
shell the following command opens the **same** store.

```sh
"$GO_ORACLE" -a 127.0.0.1 -p 14222 -js -sd "$lab/store"
```

Go can append and reopen its own files. The separate [cold takeover](DIRECT.md)
has its own admission requirements for stopped, sealed test checkpoints.
Treat `create` as a one-time operation. Disable automatic restart.
An existing destination (even an empty directory or a dangling symlink) is
refused. If the entire destination disappears, an absent name cannot prove
whether a previous disk was lost. Never repeat the creation command as a
recovery procedure. Never run it against production data.

The parent and all paths must remain under operator control. The directory
lock coordinates cooperating Rust openers. Go does not honor that lock.
Simultaneous writers, a hostile process under the same UID, live edits, shared
network storage and device power loss are outside the tested contract.

## Supported operations

- One standalone global-account file stream with one subject pattern and
  default limits, expiration disabled, no holes and contiguous sequences from
  one. A second stream, memory storage, stream reconfiguration, purge, delete,
  snapshot and restore are rejected.
- Up to 200,000 records and **8 MiB total encoded block size**, whichever comes
  first. Each record uses 30 bytes plus subject and body, with four additional
  bytes and the exact header bytes when headers are present. Normal server,
  client and protocol limits still apply.
- Binary bodies and well-formed `NATS/1.0` headers, including repeated ordinary
  fields. The only supported reserved `Nats-` field is one canonically spelled
  `Nats-Msg-Id` with a nonempty visible ASCII token. The default deduplication
  window applies. Other reserved fields are refused.
- At most one named default pull durable, deliver-all, instant replay, explicit
  acknowledgments, default 30 s AckWait, no filter. The consumer state records
  the delivered pair, ACK floor, outstanding deliveries and redelivery counts.
  Go v2 `o.dat` stores pending timestamps with whole-second precision. A timeout
  can move earlier by less than a second. Use plain `-NAK` for negative
  acknowledgments. Delayed NAK, pause, delete and policy changes are rejected.
  Pending pull requests and connection state do not transfer.

The marker and its absolute `store_dir` must occur together in one JetStream
block. Combining this mode with a handoff ID, CLI storage overrides, MQTT,
multiple JetStream accounts or a cluster is rejected. The mode cannot be
changed on reload. `-t` checks configuration syntax and selection only.

## What a successful reply means

The broker encodes the engine's current in-memory file state into a private
staging directory. The shared Rust codec writes `meta.inf`, `meta.sum`,
`msgs/1.blk`, `msgs/index.db` and, when present, `obs/<name>` with meta files
and `o.dat`. It syncs the files and validates the encoded bytes by reading
them back. No native JSON image is produced. Each change rewrites the whole
bounded stream, so this profile trades throughput and temporary disk space for
a simple commit protocol.

The broker syncs each directory up to the staged account root, checks the
identity and contents of the current tree, then exchanges the stage with
`store/jetstream` atomically. It syncs the store directory, verifies and
removes the displaced generation, syncs again and checks the published tree
before releasing a PubAck, delivery or ACK confirmation. Duplicate PubAcks
also require an intact committed tree. There is no write on normal shutdown.

On storage failure the broker withholds success and latches a storage error.
A failed or missing reply leaves the outcome uncertain. A crash before the
exchange leaves the previous generation live. After the exchange the new
generation can be visible even if the caller saw an error. Only `jetstream`
is live. An interrupted operation may leave a `nats-write-pending-*` sibling.
Never promote it or combine files from different generations. Preserve the
whole disk for inspection and verify progress independently before retrying.
The Go consumer position file has no independent checksum.

## Reproduce the checks

Run on Linux with Rust 1.88.0 and the locked dependencies cached. The first
script tests Rust logic without sockets. The process tests use fresh synthetic
disks only. The pinned oracle requires x86-64 Linux. The tracing tests require
`strace` with child tracing and injection permitted. Supply a Rust baseline
binary built from source tree `3f145d8e2a7a2be4950b3a3a29e6c6e4951ac3c5` as
`PREVIOUS` for the native upgrade check.

```sh
./verification/test_msrv.sh
./maintenance/store-compat/test_logic.sh
out=$(mktemp -d)
tools=maintenance/store-compat/tools
broker=$PWD/target/release/nats-server
python3 -B "$tools/write_go.py" --trace-exec --server "$broker" \
  --oracle "$GO_ORACLE" --out "$out/direct"
python3 -B "$tools/write_order.py" --server "$broker" \
  --oracle "$GO_ORACLE" --out "$out/order"
python3 -B "$tools/write_upgrade.py" --server "$broker" \
  --previous "$PREVIOUS" --oracle "$GO_ORACLE" --out "$out/upgrade"
```

Use the actual release path when overriding `CARGO_TARGET_DIR`. Omitting
`--oracle` from `write_order.py` runs the syscall and failure checks without
the Go follow-up. The wire tests check process arguments, payloads, headers,
message times, file identities, deduplication, ACK floors, a pending
redelivery, normal shutdown, SIGKILL, append and two cold Go opens. These
results apply only to the explicit configuration. The ordinary parity
fixtures use `-js -sd store` and still expect four raw-store differences.
