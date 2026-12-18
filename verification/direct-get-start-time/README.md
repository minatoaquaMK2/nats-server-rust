# Standalone JetStream Direct Get by time

Direct Get accepts an ordinary RFC 3339 `start_time` on both single lookups and bounded pages. It selects the first retained sequence whose stored timestamp is **at or after** the cutoff, then applies any `next_by_subj` filter. Comparison uses the instant at nanosecond precision, not the local clock spelling: UTC and an equivalent numeric offset return the same record, while one nanosecond later skips an exact match.

A cutoff beyond the retained tail and an empty stream return a bare `404` rather than an earlier record. Compaction holes are crossed using the retained records. An explicit sequence or last-by-subject selector cannot be combined with a time cutoff. Explicit null leaves the ordinary selector unchanged. Malformed timestamps are refused; this native implementation requires a timestamp within the signed 64-bit Unix nanosecond range to avoid ambiguous clock conversion.

Successful pages keep the pre-existing sequence-based continuation, byte accounting, EOB and native buffered page bounds. The selector does not advance any consumer. No support for additional time-window ceilings, multi-last, fast-path performance, clustered stores or a formal proof is implied.

Pinned reference: official Go NATS **v2.15.4**, commit `0045630c9d65e23d6173642b071d4c5d78d0de87`. See the [Direct Get request selection](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/stream.go#L6036-L6104), [memory timestamp selection](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/memstore.go#L492-L520) and [file timestamp selection](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L2933-L2999). Tests measure the exact timestamps published by each server, independently rather than expecting identical wall-clock timestamps across processes.

| Gate | Result |
|---|---|
| Prior binary, same official-client fixtures | Six time-selector differences; sequence-only continuation still worked |
| Six time-selector cases, four rounds, official `nats-py==2.17.0` | 24/24 |
| Earlier sequence-based Direct Get batch contract | 6/6 |
| Rust JetStream crate | 46 passed |
| Fixed 137-case panel | 132 matching observations unchanged; 4 raw Go directories and 1 R3 failover case remain open |

Cases include equality and +1 ns boundaries, a pre-epoch cutoff in range, UTC and numeric offsets, wildcard filtering with resumption, empty and one-record future queries, file-store compaction and orderly restart, and ordinary selector admission. Exact evidence hashes are in [results.json](results.json).

## Reproduce

Use an independently verified Go executable, [the server toolchain](../../README.md#try-it-locally) with the locked dependencies and `nats-py==2.17.0`. Use fresh output paths; the fixed matrix returns nonzero for its established gaps.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked -p nats-rust-jetstream
d=$(mktemp -d)
cp target/debug/nats-server "$d/nats-server"
python3 -B tests/snapshot/direct_get_start_time.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/scored.json"
python3 -B tests/snapshot/direct_get_batch.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/batch-regression.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

Verify the recorded evidence offline: `python3 -B -O verification/direct-get-start-time/verify.py`.
