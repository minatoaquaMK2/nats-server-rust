# Portable durable stream transfer · standalone gate

Source `b78b09b26e0adfff357880295a28f7fc678410aa`. Linux amd64 executable SHA-256 `c457c1829653258bcf0d36c4a45c8d16ea551df68eac8ae061ef15eb0b6d69e4`, Rust 1.85.1, locked dependencies, development symbols and incremental compilation off. Go v2.15.4 SHA-256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c` was used only in test runs. This increment follows the [first transfer gate](../snapshot/README.md). The [wire scope](../../parity/SNAPSHOT-TRANSFER.md) is intentionally narrow.

## Direct evidence

- [Original independent public transfer fixture](snapshot-check.json): **3/3 MATCH**. Rust → Rust, Go → Rust, Rust → Go; a different same-account TCP connection received the archive and acknowledged it. A fresh destination restored the records and durable acknowledgement floor, restarted, consumed the next record, acknowledged it, and advanced the stream. The [previous comparison](../snapshot/snapshot-check.json) failed all three; the independent [test source](../../parity/snapshot_check.py) is unchanged.
- Official nats-py 2.17.0: three complete rounds each of [ordinary Go archive](go-snap.json) and [explicit-ACK portable durable](durable-snap.json), **both directions in every round**. Each round used fresh stores and checked binary bodies, headers, nanosecond timestamps, deletion gaps, deduplication, next sequence, corrupted archive rejection and SIGKILL/restart after a successful restore. Separately [three native archive runs](native-snap.json) checked incomplete data, checksum mismatch, no overwrite, catch-up and reauthentication.
- [Eight timer checks](redelivery.json), including two Go → Go controls, captured a message after its first or second delivery while still pending. After restore and immediate forced stop, the restarted server had to redeliver it as attempt 2 or 3 with the original binary body and headers. Synchronous ACK, next delivery, and the final ACK floor after another restart were checked. All four process orders matched.
- [Owner](owner.json) and [delegated recipient](recipient.json) gates ran three times each with the subscription cache both enabled and disabled. A normal publish on a shared inbox still reached both subscribers before and after transfer. Re-CONNECT revoked the relevant upload or download, later interest did not rebind delivery, and the same subject in another account received no data.
- A first split-client nats-py run timed out after flush-only SUB setup. In 2.17.0 the client can send PING before its pending SUB queue drains. We changed test setup to require a real same-connection self-delivery before another socket acts; no product changes, transfer retries or extended timeouts. The original failure hash and both fixture digests are in the [combined report](results.json). The independent raw test uses its own same-socket PING after writing SUB and was not edited.

## Other gates and limitations

- 116 workspace tests plus ten separate Go-backed tests; 78/83 baseline and 54/54 extended. The fixed suite is **still red**: four direct filesystem/ACK handoff tests and normal clustered JetStream failover. The direct Go-store refusal guard is deliberate. Public backup is not opening a Go store, an in-place migration, or proof of Raft interoperability. Do not mix live data directories.
- All **32/32 model pairs matched on one unchanged full replay** on this revision: eight fixed seeds × four models × 500 steps, 64 operation logs verified byte-for-byte. The [earlier revision's failed full campaigns](../snapshot/replay-history.json) remain recorded. This is not a finding that their Go reference timeouts have been eliminated.
- The [combined report](results.json) also records 65 registered CLI examples, 70/101 configuration examples, 13 alias behaviors and 31 live CLI/config effects, 11/13 sampled monitor schemas and three 13/13 monitor behavior rounds. TLS, WebSocket compression, MQTT and official client smoke checks passed in the described subsets. Four transport admission examples still differ from Go.
- No guarantee for live stream mutation during capture, multiple transfer subscribers, unsupported consumer policies or large archives. This gate does not host the separate R3 experiment. The [prior route matrix](../routes-ws/README.md) remains scoped to its own executable.
- [Five selected Anneal leaves](../PROOFS.md): strict and contained-alpha checks both stopped at unavailable OS containment. The additional [restore gate](../../crates/nats-rust-jetstream/proof-restore/README.md) is a Boolean and length check, **not** end-to-end verification of parsing, durability or transfer. The earlier local diagnostic is tainted and both inspection policies reject it.

## Reproduce

Follow the [prior build and client prerequisites](../routes-ws/README.md), with the pinned Go reference at `$NATS_GO_ORACLE`. From the repository root, using fresh result paths:

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked --workspace
cargo test --locked -p nats-rust-routes --test mixed -- --ignored
R="$PWD/target/debug/nats-server"
G="$NATS_GO_ORACLE"
T=tests/snapshot
python3 -B parity/snapshot_check.py --go "$G" --rust "$R" --report target/check-transfer.json
python3 -B "$T/public_api.py" "$R" --repeat 3 --report target/check-native.json
python3 -B "$T/go_interop.py" "$R" "$G" --repeat 3 --report target/check-plain.json
python3 -B "$T/go_interop.py" "$R" "$G" --durable --repeat 3 --report target/check-durable.json
python3 -B "$T/owner_scope.py" "$R" "$G" --repeat 3 --report target/check-owner.json
python3 -B "$T/recipient_scope.py" "$R" --repeat 3 --report target/check-recipient.json
python3 -B "$T/redelivery.py" "$R" "$G" --report target/check-redelivery.json
```
