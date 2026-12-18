# Ordinary JetStream pull request limits

The Rust standalone server already checked configured pull maxima, but reported excess requests as generic `400` replies. It now emits the same header-only **409 Conflict** response and measured limit label as pinned Go NATS Server **v2.15.4**:

| Configured bound | Example description |
|---|---|
| `max_batch` | `Exceeded MaxRequestBatch of 2` |
| `max_expires` | `Exceeded MaxRequestExpires of 250ms` |
| `max_bytes` | `Exceeded MaxRequestMaxBytes of 4096` |

When several limits are exceeded, the check order is batch, expiry, then byte maximum. Expiry descriptions use exact duration spelling and keep meaningful nanosecond digits. Exactly allowed maxima and the ordinary omission of expiry or max-bytes still work. A rejected pull does not consume or queue a message. An ordinary ACK+NEXT can acknowledge its already-delivered message even when the next request exceeds a limit; refusing the next leg does not undo that acknowledgement.

Malformed requests still get `400`. Exceeding a configured request cap is distinct from an admitted byte budget that is too small for its next record, an admitted pull timing out with `408`, a `Batch Completed` residue, or the existing ordinary `MaxWaiting` admission conflict. This increment does not change creation-time validation, heartbeat overflow behavior, server-wide policy, or other pull priority and topology modes.

Pinned upstream [request maximum handling](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L4806-L4833). Exact source, executable and harness hashes are in [results.json](results.json).

| Gate | Result |
|---|---|
| Previous frozen Rust executable | 6 wire-response differences, 1 existing match |
| Seven cases, four independent rounds using unmodified `nats-py==2.17.0` | 28/28 Go/Rust comparisons |
| Earlier byte-budget wire contract | 6/6 |
| JetStream Rust crate | 43 passed |
| Fixed compatibility panel | 132/137 selected projections unchanged; 4 raw Go store and 1 three-replica failover cases remain open |

Positive JetStream pulls in the comparator use dedicated reply subscriptions. Data frames retain the original wire subject, so a generic Core request multiplexer cannot reliably route those frames by inbox token; the preliminary diagnosis did not count as an engine discrepancy. The audited standalone paths do not establish full parity, performance, general clock behavior, or an accepted formal proof.

## Reproduce

Use an official reference binary matching the pinned digest, [the server toolchain](../../README.md#try-it-locally) with the locked dependencies, `nats-py==2.17.0`, and fresh report paths. The fixed comparison panel intentionally returns nonzero.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked -p nats-rust-jetstream
d=$(mktemp -d)
cp target/debug/nats-server "$d/nats-server"
python3 -B tests/snapshot/pull_request_limits.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/scored.json"
python3 -B parity/pull_byte_budget.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/byte-regression.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

To audit the saved evidence offline without either binary: `python3 -B -O verification/pull-request-limits/verify.py`.
