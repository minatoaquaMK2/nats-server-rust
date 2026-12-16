# Standalone sequential JetStream Direct Get batches

The native server now supports a scoped read-only page of stored messages on `$JS.API.DIRECT.GET.<stream>` when Direct Get is enabled. Use a sequence, an optional `next_by_subj` filter, a positive `batch`, and optionally `max_bytes`. A batch can skip holes from retention, has an inclusive starting sequence, and emits matches in stream order. For a wildcard filter, the pending hint counts the matching suffix, not unmatched subjects.

Responses carry the original body and stored headers, exact stored timestamp, stream/subject/sequence, remaining match count and previous emitted sequence. A successful page ends with `204 EOB` and its last sequence; a query with no result emits a bare `404 Message Not Found`, not an EOB. Resume at one greater than the last returned sequence. Batch zero is a unary lookup, not a one-message batch; batch one includes its EOB.

The caller's byte threshold is a soft total of stored subject, headers and body. The response that reaches the threshold is sent in full. Separately, the native buffered implementation limits the page to 4,096 data frames and conservatively accounts it against the host pending-client limit, capped at 64 MiB. A page stopped by that bound still returns the last sequence and pending hint. A first record that cannot fit the native buffered page returns 413. This native bound is not a claim about upstream overflow or large-page behavior.

No consumer is created or advanced. This scope does not include `multi_last`, timestamp/up-to selectors, payload-only modes, load/cluster behavior or a formal proof. The Go server is the pinned official **v2.15.4** executable; its [Direct Get page behavior](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/stream.go#L6036-L6151) and the [Direct Get ADR](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-31.md) describe this API. Exact input hashes are in [results.json](results.json).

| Gate | Result |
|---|---|
| Prior Rust executable | All six batch scenarios returned the existing unsupported-body status |
| Six ordinary Go/Rust comparisons using official `nats-py==2.17.0`, four independent rounds | 24/24 |
| Rust JetStream crate | 45 passed |
| Fixed compatibility panel | 132/137 selected observations unchanged; 4 raw Go store and 1 R3 failover cases still differ |

The official-client cases cover wildcard resume, compacted holes, soft byte thresholds, no results, zero/one distinction, and file-store restart without advancing an ordinary durable consumer. Unit checks exercise filter metadata and the native page bound separately.

## Reproduce

Use a verified executable corresponding to the official Go reference SHA-256, the pinned Rust/Cargo lock and `nats-py==2.17.0`. Start with empty output directories. The fixed panel intentionally returns nonzero for established gaps.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked -p nats-rust-jetstream
d=$(mktemp -d)
cp target/debug/nats-server "$d/nats-server"
python3 -B tests/snapshot/direct_get_batch.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/scored.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

Audit the saved evidence without either binary: `python3 -B -O verification/direct-get-batch/verify.py`.
