# Public JetStream stream backup and restore (standalone Rust)

This is the isolated transfer slice based on Rust server `726559cb13aeefd11d00d135e8671bce7e369178`, checked against [official nats-server v2.15.4](https://github.com/nats-io/nats-server/tree/v2.15.4) source and Linux AMD64 release. It performs real NATS TCP operations on temporary stores. It is not a complete JetStream compatibility claim, a data-directory migration tool, or an authenticated backup container.

## Wire contract

Connect directly to the server/account that owns the standalone file stream. The caller needs permission to publish the API and data/control subjects and to subscribe to its ordinary inboxes. Prefer **one connection**. For a split download, use a fresh unique inbox and establish a single exact ordinary subscription on the recipient connection in the same account before the manager requests SNAPSHOT. That designated recipient acknowledges download chunks. Upload remains strictly tied to its initiating connection.

| Operation | Subject | Data |
|---|---|---|
| Negotiate download | `$JS.API.STREAM.SNAPSHOT.<name>` | JSON `deliver_subject`, optional `chunk_size`, `window_size`, `no_consumers`, `jsck`; result `config` and `state` |
| Download data | Requester's ordinary `deliver_subject` | Nonempty payload, reply is `$JS.SNAPSHOT.ACK.<name>.<nonce>.<bytes>.<index>`. Publish an empty ACK to that exact subject. Empty 204 frame ends download. |
| Negotiate upload | `$JS.API.STREAM.RESTORE.<name>` | JSON `config` and `state` from SNAPSHOT; result `deliver_subject` |
| Upload data | Returned `$JS.SNAPSHOT.RESTORE.<name>.<nonce>` | Use a request for each nonempty chunk. Empty reply acknowledges staging only. Empty chunk is EOF; final `stream_create_response` acknowledges an installed stream after persistence. |

Maximum archive 16 MiB, chunk 1 MiB, effective download window 512 KiB or one chunk, four transfers per account. Inactive incomplete sessions expire after five seconds (two seconds to establish download interest), and none survive owner disconnect, accepted reauthentication on either participant connection, or process restart. The 120-second total limit bounds slow transfers. Network transfer uses staged anonymous temporary files; parsing/validation and atomic existing store commit are synchronous. Control subjects with locally generated transfer nonce shape are unicast and not forwarded as ordinary Core NATS traffic. Unrelated Core publishes under the same broader subject prefix keep their normal behavior. The requester is preferred if already interested; otherwise only one pre-existing same-account exact subscriber may be delegated. Multiple eligible recipients are rejected. Once bound, later subscriptions do not rebind or fan out the transfer. Cross-account, route-forwarded and service-import transfers remain out of scope.

By default SNAPSHOT emits ordinary Go `NATSARC1`/S2 when the scope below is representable, otherwise native `NRJSNP01`. To demand one format on a Rust source, pass `archive_format: "go-v2.15.4"` or `"native-v1"`. These are Rust-only optional request fields; Go does not need an extension to restore a supported Rust archive. RESTORE detects the format from its bytes.

## Delivered scope and limits

- **Native-v1:** small standalone limits-retention file streams, historical records and holes in sequence numbering, exact binary headers/body/time, deduplication, and durable consumer configuration, ACK floor, pending records and next delivery cursor. `no_consumers` omits all consumers; otherwise only named durables are included. Non-durable requests (e.g. a pending fetch or route subscription) aren't persisted. SHA-256 detects corruption, not authenticity.
- **Go NATSARC1 subset:** verified with published v2.15.4 in both directions for nonempty, nonexpiring limits-retention uncompressed file streams with zero consumers or up to 64 portable file-backed explicit-ACK, unfiltered DeliverAll pull durables (up to 1,024 pending records per consumer), and up to 8 MiB logical message storage. Portable durable archives preserve delivered sequence, acknowledged floor and valid pending delivery counters; use `no_consumers` to omit incompatible consumers. Preserves message data, headers, sequence numbers, timestamps, internal and trailing deletion gaps, and dedupe for existing archived messages. Go decompression support includes ordinary compressed S2 and CRC32C, Rust encodes allowed uncompressed S2 framing. Go's archive does not carry all native transient or tombstoned dedup entries, stream created timestamp, or unarchived consumer state; those are not purported to transfer. Live stream mutation during transfer is not used for comparison.
- **Not delivered:** Go legacy S2/tar archives, ordinary Go file formats or direct opening of a Go data directory, mixed Go/Rust replicas, stream redistribution or R3 snapshots, transformer/mirror/source streams, memory/interest/workqueue archives, Go TTL/expiring streams, Go consumer modes outside the restricted portable durable subset, arbitrarily large streams, identical advisories/errors/window semantics, or throughput parity. An unsupported cross-engine archive is rejected, not partially installed. No legacy archive filesystem paths are interpreted.
- SHA and framing checks, supported profile, subject, sequence, resource limits, and config/state agreement run before commit. Hold requested name exclusive during restore; recheck name and subject overlap under the account lock at EOF. Commit is temp write, fsync, rename, directory fsync. If a persistence error occurs after rename, outcome is indeterminate until restart and no positive response is sent.

## Reproduce

Use the [server toolchain](../README.md#try-it-locally), the official Go 2.15.4 Linux AMD64 binary (SHA-256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`), Python 3 and `nats-py==2.17.0`.

```sh
cargo test --locked -p nats-rust-jetstream
cargo build --locked --bin nats-server
python3 tests/snapshot/public_api.py target/debug/nats-server --repeat 3 --report native.json
python3 tests/snapshot/go_interop.py target/debug/nats-server /path/to/go/nats-server --repeat 3 --report go-interop.json
python3 tests/snapshot/go_interop.py target/debug/nats-server /path/to/go/nats-server --durable --repeat 3 --report go-durable.json
```

The standalone lab's binary alias is `nats-server-snapshot-durable` to avoid overwriting other test candidates; the patch keeps the regular `nats-server` target. The scripts require ephemeral loopback TCP listeners, disposable local stores, and SIGKILL support. They check executable SHA before and after acquisition, and refuse to overwrite an existing JSON report. The receiver is terminated immediately after a positive final answer, then restarted with the same new store. Transfer data and secrets are synthetic; no production data are touched.

A [scoped Anneal proof](../crates/nats-rust-jetstream/proof-restore/README.md) targets the production leaf that admits commit only when the full decoded archive validates, the destination remains clear, and the received byte count is within bounds. The full validation, locking and disk durability are tested separately, not proved by this scalar leaf.
