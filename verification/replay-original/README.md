# Standalone JetStream original-speed replay

The standalone Rust server now accepts the standard `replay_policy: "original"` option. The pinned reference is official Go NATS Server **v2.15.4**, commit `0045630c9d65e23d6173642b071d4c5d78d0de87`. Production source `0bc2a653dbce4c6e26ff57b1ca50315c1e1e1162` left the previous branch untouched. See [results.json](results.json) for exact executable and fixture hashes.

## Observable behavior

- The first eligible historical message is immediate. For the following history, wait the adjacent stored timestamp gap after selecting delivery. An idle downstream reader does not spend that gap before the next pull arrives. Very short or nonpositive gaps do not create a deliberate wait.
- A pull record accepted before the request deadline can be sent after that deadline. A selected but not sent record does not advance the native delivery or ACK state. The timer yields the broker lock and uses an event-loop wake in addition to the existing maintenance timer. When the consumer reaches an ordinary empty live tail, later queued live publications are no longer paced.
- Pull and push have the same historical timing. The ordinary consumer update API cannot change the original replay policy. An orderly file-store restart and a native archive restore preserve replay configuration and committed positions, and pace the unread history freshly. They do not preserve an old outstanding pull, an old recipient or the expired wall-clock timer.

These are scoped observations on local standalone memory/file streams. The tests do not establish exact wall-clock precision under arbitrary load, operations racing initial catch-up, every pause/redelivery/filter combination, portable Go archives for original replay consumers, clustered JetStream, raw Go store interoperability, or a formal proof. Explicit requests for the restricted Go archive profile still fail; the native archive path is tested separately.

Pinned upstream: [replay policy definition](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L381-L398), [select-before-pacing and wait](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L5657-L5724), and [catch-up boundary](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L5768-L5779).

## Exact evidence

| Gate | Result |
|---|---|
| Seven original-policy behaviors, four independent Go/Rust rounds with `nats-py==2.17.0` | 28/28 |
| Short historical gaps and unrelated ordinary Core traffic while history is delayed, four rounds | 8/8 |
| Native archive/restore via the public stream API, including exact ACK floor and unread witness | 3/3 |
| Previous pull byte-budget and cumulative ACK compatibility | 6/6 + 4/4 |
| JetStream Rust crate tests, including deterministic scheduling/cancellation | 39 pass |
| Fixed 137-case panel | 132 matching projections unchanged; 4 raw Go store and 1 R3 failover cases remain open |

The recorded wall-clock values are kept as observations with tolerances; Go and Rust are compared on the contract, not on identical timestamps. In the short timing samples the Rust delivery phase took 127–136 ms for seven intervals recorded over 118–124 ms. In the independent traffic samples an ordinary Core self-delivery completed in 2–6 ms while the next historical replay was still scheduled at about 430 ms. This is not a general performance benchmark.

## Reproduce

Use a reference executable matching the pinned official SHA-256, unmodified `nats-py==2.17.0`, and fresh reports. The baseline matrix intentionally exits nonzero while known gaps remain.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked -p nats-rust-jetstream
d=$(mktemp -d)
cp target/debug/nats-server "$d/nats-server"
python3 -B tests/snapshot/replay_original.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/scored.json"
python3 -B tests/snapshot/replay_original_precision.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --repeat 4 --report "$d/precision.json"
python3 -B tests/snapshot/replay_original_archive.py --rust "$d/nats-server" --repeat 3 --report "$d/archive.json"
python3 -B parity/pull_byte_budget.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/pull-regression.json"
python3 -B tests/snapshot/cumulative_ack_sync.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --report "$d/ack-regression.json"
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$d/nats-server" --out "$d/fixed"
```

To audit the saved evidence offline without either binary, run `python3 -B -O verification/replay-original/verify.py`. The audit binds the exact source, fixtures and binaries to separate old-admission, live timing, archive and fixed parity records.
