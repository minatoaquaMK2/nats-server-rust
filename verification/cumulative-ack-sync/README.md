# Ordinary AckAll confirmed ACK after cumulative settlement

Native runtime `066ca51bb049dcec72da33b7b7debf0cdfd4149e`, based on the
sealed [DeliverByStartTime](../consumer-start-time/README.md) checkpoint.
The tested binary is `ee3cf0fd2c996d9187b43c1e6ae26887b9ca4498a842a1aa31c4defe8f9f50c2` (Linux amd64).

When reader B's ordinary cumulative ACK settles reader A's earlier delivery
on that same consumer, reader A can still ask the server to confirm that
earlier legitimate ACK. The broker responds once to that request without
applying a new acknowledgement, advancing the floor a second time, changing
retention, refreshing activity, or enqueueing a new pull. This path is
limited to ordinary successful ACK replies for settled positions within
the same consumer's already delivered range. Normal explicit ACK, NAK,
progress and compound pull operations are not changed.

[Pinned Go code](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L3937-L3977)
confirms that its already-settled cumulative ACK case is a no-op which
still returns a confirmation. The [consumer policy description](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md)
explains that AckAll is shared across subscribers of a pull consumer,
not across other consumers or streams.

## Results

- [Four prior divergences](before.json): all official Go controls passed
  on the same ordinary operations. Previous Rust correctly moved the
  cumulative floor, then the other reader's AckSync timed out.
- [16 comparisons](scored.json): four cases repeated four times with
  official nats-py 2.17.0. Cover two real pull readers, preserved
  interest of a second consumer on the same stream, orderly restart
  with a retained floor and reply from the original real delivery, and
  independent streams with the same consumer name.
- 35 JetStream Rust tests. One new deterministic test binds a real
  engine-issued ACK subject to unchanged state across repeated requests
  and store reopen. The client restart test separately observed no native
  persisted image byte change due to the no-op confirmation.
- Fixed [83 baseline](baseline.json) + [54 extension](extended.json)
  remain 132/137, all 132 previously matching observations unchanged.
  Four Go raw-store cases and ordinary clustered R3 failover remain
  unresolved. [Refusal](guard.json) is not interoperation.

No cluster mixed-Go results, unrelated ACK variants, or crash durability
guarantee are claimed for this increment. No accepted formal proof. The
native-only settled acknowledgement invariant is tested, not proven.

## Reproduce

Run on disposable loopback stores with [the server toolchain](../../README.md#try-it-locally), Python 3.11+, nats-py
2.17.0 and the official NATS v2.15.4 linux-amd64 reference executable
with SHA-256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`.

```sh
: "${NATS_GO_ORACLE:?point to the pinned Go binary}"
cargo build --locked
cp target/debug/nats-server target/ack-sync-candidate
cargo test --locked -p nats-rust-jetstream
python3 -B tests/snapshot/cumulative_ack_sync.py --go "$NATS_GO_ORACLE" \
  --rust target/ack-sync-candidate --rounds 4 --report target/ack-sync-fresh.json
# Known nonzero exit, five out-of-scope fixed cases.
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust target/ack-sync-candidate \
  --out target/ack-sync-fixed-fresh
python3 -B verification/cumulative-ack-sync/verify.py
```

The [receipt manifest](results.json) associates source, test and report
hashes for the exact binary. The offline verifier does not rerun servers
or serve as a signature.
