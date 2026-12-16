# Standalone JetStream Direct Get MultiLast

With `allow_direct` enabled, a Direct Get request containing a nonempty `multi_last` array returns the latest retained record per matching **concrete subject**, once, in stream-sequence order. Overlapping wildcard and literal filters do not duplicate records. Result pages keep the original payload, stored headers and timestamp.

A positive `up_to_seq` is an inclusive ceiling. The tested Go `up_to_time` mode is an **exclusive** RFC 3339 cutoff; like the existing start-time mode, the native implementation requires signed 64-bit Unix nanoseconds. If neither ceiling is supplied, the stream's current last sequence becomes the ceiling. A successful EOB carries `Nats-UpTo-Sequence`. To continue, send the same filters, `seq` equal to the previous EOB's last sequence plus one, and the EOB's `up_to_seq`. This fixes the read ceiling across later appends. It does not preserve records subsequently removed by retention or other operations.

The ordinary batch and soft stored-byte thresholds apply after selecting the last-per-subject snapshot. The record that crosses the byte threshold is sent whole. More than 1,024 selected subjects returns bare `413 Too Many Results` before applying the page size. No matching snapshot returns bare `404 No Results`. If the selected snapshot exists but the supplied resume sequence has already passed its last record, it returns empty EOB with the same ceiling and zero pending. A native input guard limits the selector list to 1,024 filters, and the existing independent native buffered-page bound still applies.

No consumer is created or advanced. This is standalone read compatibility, not a cluster/snapshot-migration, performance, arbitrary permission, payload-only or formal-proof claim.

Pinned Go v2.15.4 [multi-page handler](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/stream.go#L5951-L6034) and [memory-store candidate ordering and deduplication](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/memstore.go#L856-L943). Exact source, executable and fixture hashes are in [results.json](results.json).

| Gate | Result |
|---|---|
| Prior frozen Rust, same seven Go cases | All seven differed on MultiLast |
| Seven cases × four Go/Rust rounds, official nats-py 2.17.0 | 28/28 |
| Existing Direct Get sequence and start-time regressions | 6 + 6 |
| Rust JetStream crate | 47 passed |
| Fixed 137-case panel | 132 selected projections unchanged; 4 raw Go store cases and 1 R3 failover case still differ |

## Executable regression

The comparator and its adapters are tracked in Git, not reconstructed from reports: [MultiLast client comparator](../../tests/snapshot/direct_get_multilast.py) and [native unit regression](../../crates/nats-rust-jetstream/src/direct_batch.rs). Use the pinned official Go executable, nats-py 2.17.0 and the checked-in lockfile.

```sh
d=$(mktemp -d)
cargo build --locked --bin nats-server
cp target/debug/nats-server "$d/nats-server"
cargo test --locked -p nats-rust-jetstream multilast_deduplicates_filters
python3 -B tests/snapshot/direct_get_multilast.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --case overlap_latest --case pinned_sequence_resume --report "$d/smoke.json"
python3 -B tests/snapshot/direct_get_multilast.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/full.json"
python3 -B tests/snapshot/direct_get_batch.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/previous-batch.json"
python3 -B tests/snapshot/direct_get_start_time.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/previous-time.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

The fixed panel intentionally exits nonzero while known gaps remain. To avoid compiling dependencies per isolated checkout, a known-compatible owned scratch output can be supplied as `CARGO_TARGET_DIR`; first freeze prior executables outside its mutable `debug` outputs, don't reuse an active build directory, and copy the candidate before exercising it. This run reverified the previous frozen executable digest after cache reuse; no previous source or receipts were edited.

To audit the saved evidence without running processes, use `python3 -B -O verification/direct-get-multilast/verify.py`.
