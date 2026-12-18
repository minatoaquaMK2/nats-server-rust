# DeliverLastPerSubject initial positions

The native standalone JetStream consumer now initializes the delivered stream position and the stream ACK floor just before the earliest record selected by `last_per_subject`, rather than just before the stream's first record. Both consumer sequence counters still start at zero. This matches observed Go NATS Server **v2.15.4** behavior; the initial positions are exposed by create and ConsumerInfo before the first pull.

For example, if the selected historical records are stream sequences **4 and 5**, the delivered position and ACK floor both start at **3**. Sequences **4 and 5** are delivered as history. Even if two later publications to the same subject were already queued before the first pull, the live tail still delivers **both** of them, not just the latest. None of the delivery, ACK or persistence handling needed changing.

When a nonempty stream has no matching history, the configured starting choice follows the existing last sequence, clamped to the stream's lower bound. The next ordinary matching publications are still all delivered. An already compacted stream with `max_msgs_per_subject=1` instead keeps the upstream fast path at the stream's first position.

Pinned upstream selector: [DeliverLastPerSubject and fallback](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L6588-L6617) and [initial ACK floor](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L6649-L6677). Exact Rust and Go executable digests, source hashes and report hashes are in [results.json](results.json).

| Gate | Result |
|---|---|
| Prior frozen Rust vs the same Go and nats-py fixtures | 5 initial-position differences, 1 existing match |
| Six cases, four rounds, unmodified `nats-py==2.17.0` on both engines | 24/24 |
| Rust JetStream crate | 41 passed |
| Adjacent ReplayOriginal live boundary and timing checks | 2/2 |
| Fixed 137-case panel | 132 matching observations unchanged; 4 raw Go store and 1 R3 failover cases still differ |

The six cases check wildcard plus queued live records, multiple filters, no matching history, compacted history, orderly restart after a historical ACK, and no-ACK consumer positions. These observations do not establish clustered behavior, live filter mutations, performance parity or any formal proof.

## Reproduce

Use an official verified Go reference executable, [the server toolchain](../../README.md#try-it-locally) and a locked build, unmodified nats-py 2.17.0, and a new report directory. The fixed comparison panel intentionally exits nonzero.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked -p nats-rust-jetstream
d=$(mktemp -d)
cp target/debug/nats-server "$d/nats-server"
python3 -B tests/snapshot/last_per_subject_boundary.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/scored.json"
python3 -B tests/snapshot/replay_original.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --case pull_vs_instant --case live_tail --report "$d/replay.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

To audit the recorded evidence offline: `python3 -B -O verification/last-per-subject/verify.py`.
