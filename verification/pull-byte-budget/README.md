# Standalone JetStream pull byte budget

Production: `c06a5d169ca97361fe62892b0d87c8c1bdec64b8`; reference: official Go NATS Server `v2.15.4` at `0045630c9d65e23d6173642b071d4c5d78d0de87`. Exact executable and test inputs are in [results.json](results.json).

A pull request with both `batch` and `max_bytes` completes as follows:

- **The requested count is delivered, with positive bytes left.** After the last data message, send an empty `409 Batch Completed` status with `Nats-Pending-Messages: 0` and the exact amount of `Nats-Pending-Bytes` left.
- **The byte budget is exactly used.** Complete without a new status frame. A pull that did not request a byte budget also keeps its ordinary terminal behavior.
- **The next record will not fit.** The existing `409 Message Size Exceeds MaxBytes` remains distinct; that record is still available to a later eligible pull. Partial request expiry still sends its existing `408 Request Timeout` with actual residue.

The accounting covered here includes the transmitted data, headers, original subject and server-issued ACK reply, and excludes the inbox. Headers-only deliveries count their emitted header block, including `Nats-Msg-Size`, rather than their omitted data. Ordinary explicit acknowledgements still advance the floor only on acknowledgement.

Pinned Go [budget check](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L4610-L4635), [frame accounting](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L5664-L5670), and [count completion](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L5745-L5759) correspond to the compared behavior.

| Gate | Observed |
|---|---|
| Unchanged six-case raw fixture, original Rust binary | 3 matches; 3 timeouts waiting for the omitted status |
| Six cases, three independent new rounds | 18/18 comparison matches |
| Unmodified official `nats-py==2.17.0` | 4/4 comparisons: budget NEXT request, explicit AckSync, ordinary next fetch and final ACK floor |
| JetStream crate | 36 passed |
| Fixed compatibility panel | 132/137 matched projections unchanged; 4 raw Go store operations and 1 replicated failover still fail |

The scoped checks use normal client requests, local disposable processes and standalone memory or file streams. They do not show distributed, performance, general persistence or full API equivalence. This milestone makes no formal proof claim and does not change the existing guard that rejects raw Go store directories.

## Reproduce

Use a verified executable from the official upstream release as `NATS_GO_ORACLE`, the pinned compiler/Cargo lock, and a fresh output directory. The scripted official-client comparison needs `nats-py==2.17.0`. The fixed panel is expected to exit nonzero while its five known gaps remain.

```sh
cargo build --locked --bin nats-server
cargo test --locked -p nats-rust-jetstream
d=$(mktemp -d)
cp target/debug/nats-server "$d/nats-server"
for i in 1 2 3; do
  python3 -B parity/pull_byte_budget.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/wire-$i.json"
done
python3 -B tests/snapshot/pull_byte_budget_client.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/client.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

To audit the bundled recorded evidence without binaries or network, use `python3 -B -O verification/pull-byte-budget/verify.py`. It checks the exact fixture hashes, report provenance, intended before/after cases and prior fixed-panel observations.
