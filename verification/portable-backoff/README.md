# Portable JetStream BackOff archives

This increment uses public `STREAM.SNAPSHOT` and `STREAM.RESTORE` to
move a file stream and its explicit pull durable between official Go
v2.15.4 and native Rust. The retry clock is anchored to the durable's
existing absolute timer, not the backup time or restore time. The
active attempt, original delivery sequence, ACK floor, and normalized
BackOff schedule survive the transfer.

The Go archive keeps a pending record's timer base and previous retry
count. Rust keeps an absolute deadline and total deliveries. Conversion
subtracts the active attempt's BackOff interval on export; import adds
that same interval. Neither direction uses the first `ack_wait` for a
record already on a later attempt. This is compatible with the pinned
[Go pending timer](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L6310-L6378).
The Go server can round its local consumer timestamp to seconds on
restart. The real-process test checks bounded elapsed time, not exact
clock precision of a different implementation.

Scope: existing bounded, non-expiring, stand-alone limits-retention
file streams and unfiltered, DeliverAll/ReplayInstant, explicit pull
durables with positive BackOff intervals. This does not add ReplayOriginal,
zero-step BackOff, other ACK/delivery profiles, or clustered archive
migration. The migration tests exchange only public archive bytes; neither
engine reads the other engine's raw recorded state. Explicit native-v1 remains available. Older native-only BackOff results
in the earlier acceptance directory apply to their exact checked-out
revision, not this new archive-selection profile.

## Run it

From repository root, with [the server toolchain](../../README.md#try-it-locally), Python with unmodified
nats-py 2.17.0, and the official Linux amd64 Go server
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`:

```sh
cargo build --locked --bin nats-server
python3 -B -O verification/check.py --track archive \
  --only archive-backoff-portable --go "$NATS_GO_ORACLE" \
  --rust target/debug/nats-server --rounds 2 --out target/backoff-portable-fresh
python3 -B verification/check.py --rust target/debug/nats-server --out target/backoff-quick-fresh
```

The portable gate uses a Go→Go control, Go→Rust, Rust→Go (explicit Go
format), Rust→Rust (default Go format), and Rust→Rust (explicit native
format) with a second attempt already pending. Each sequence backs up,
streams the archive through the public upload channel, receives terminal
ACK, kills/restarts the destination, observes attempts 3 and 4, and waits
for confirmed ACK advancing the floor. The fixture inserts time between
the latest original send and migration, discriminating a reset timeout.
The dedicated Rust regression checks exact per-record deadlines and tail
clamping independently of wall-clock timing.

## Stored evidence

- [Go-only](go-controls.json) 3/3; [prior Rust](before.json) rejects both
  mixed directions and chooses native-v1 when default portable output is
  expected. Existing native-v1 was already functional.
- First [5 topology cases](first.json) plus [10 repeated cases](portable.json)
  pass on the same exact build. [Merged quick and scoped gate](merged.json)
  includes 2 native BackOff transfers, 12 earlier standalone BackOff
  comparisons, existing portable and PAUSE archives, Cargo and real-wire checks.
- The [first combined run](fixture-calibration.json) exposed a test-only assertion: it asked the Rust
  scheduler whether it could deliver with no waiting pull. The test now
  enqueues an ordinary pull and verifies it really emits the overdue
  delivery; product code and binary were unchanged. That first combined
  run is not counted as passing.
- [83 baseline](baseline.json) and [54 extension](extended.json) cases
  still produce exactly 132 matched projections. The four raw-store
  interop cases and one standard clustered JetStream failover case
  remain incompatible. [Raw store refusal](guard.json) is separate and
  is not migration compatibility.
- Run `python3 -B -O verification/portable-backoff/verify.py` to audit the
  stored receipts and exact hashes. This is not a formal proof or release
  attestation. The live test command above does not read these receipts.
