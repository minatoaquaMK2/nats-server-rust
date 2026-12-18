# Reconstructed standalone Consumer PAUSE

This is a new source recovery after the cloud scratch reset, based on
`df9a22ea957be8b1ce894bf74e6c4ad76015bc9f`. Product source
`fa577b0340bcbf7f4173591871b7b2b3261ba354`. Linux candidate SHA-256
`f09052513e372ca9325440795172c1454ebbf8d49688737c433744f7bea40dd6`.
A second build from that clean source produced the same bytes on this host.
This is **not** the vanished `c5bb8ba` or `cef77b8` artifact or evidence.

The standalone scope is the dedicated Consumer PAUSE/resume API, deadline on
creation and preservation on normal updates, push heartbeat and pull status
while paused, resume of fresh or redelivered messages, account-local once-only
transition advisory, projected consumer information, durable deadline and
transient waits on restart, and deadline roundtrip through the supported public
snapshot/restore profile. The host checks deadlines on its normal timer and
before operations; this is not a real-time guarantee. Ordinary Core routing,
auth and the Go raw-store refusal were not loosened.

## Fresh checks, same exact executable

- [24 PAUSE results](pause.json): eight official nats-py 2.17.0 cases per round
  in three clean comparisons against the exact official Go v2.15.4 binary.
- [15 snapshot results](archive.json): Go↔Rust both directions, both pure
  controls, and Rust native archive, repeated three times. The receiver
  confirmed terminal restore, was killed and restarted, then proved the same
  deadline remained and explicit resume delivered/acknowledged sequence 1.
- Workspace: 133 passed, 10 opt-in route fixtures skipped by default and
  then all 10 run and passed. Independent isolated JetStream run: 27 passed.
  Counts overlap; do not add them into a feature or parity percentage.
- Fixed [83 baseline](baseline.json) + [54 extended](extended.json): 132/137.
  Four raw disk interop and one ordinary clustered R3 failover case still fail.
  The separate [storage refusal](guard.json) does not count as interop.
- The earlier [unscored Go control](known-first-oracle.json) queued a nonzero
  expiry with `no_wait`; it timed out and no candidate was inferred. Go
  explicitly zero-expiry immediate 404 and waiting-pull expiry are separate
  final probes. The [corrected timer calibration](timer-corrected-go.json)
  uses a deterministic fractional shape to avoid a lexical trailing-zero
  mismatch. Interrupted unfinished runs were not promoted to results.

The [manifest](results.json) binds code and reports. No new Anneal verdict
was accepted. The Boolean gate is a production source function and was
covered by engine tests, not a formal theorem. Prior artifact receipts
describe earlier executable identities. Protocol-version admission and
mixed-Go JetStream Raft are outside this reconstructed increment.

## Run again on local disposable Linux stores

Pin the official NATS v2.15.4 Linux amd64 executable to SHA-256
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`.
Use [the server toolchain](../../README.md#try-it-locally), Python 3.11+, nats-py 2.17.0, and the normal Cargo/C build
prerequisites. From the root:

```sh
: "${NATS_GO_ORACLE:?set to the exact Go reference executable}"
cargo build --locked
cp target/debug/nats-server target/pause-candidate
cargo test --workspace --locked
cargo test --locked -p nats-rust-routes --test mixed -- --ignored
python3 -B tests/snapshot/recovered_pause.py --go "$NATS_GO_ORACLE" \
  --rust target/pause-candidate --repeat 3 --report target/pause-fresh.json
python3 -B tests/snapshot/recovered_pause_archive.py --go "$NATS_GO_ORACLE" \
  --rust target/pause-candidate --repeat 3 --report target/pause-archive-fresh.json
# This fixed compare exits 1 while the five known gaps remain.
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" \
  --rust target/pause-candidate --out target/pause-fixed
```

`python3 -B verification/consumer-pause-recovered/verify.py` checks this
particular archive's receipts and bound sources offline. It neither reruns
the live scenarios nor functions as a signature.
