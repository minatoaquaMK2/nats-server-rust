# Standalone JetStream consumer BackOff

Native implementation based on `bd9ed01998a7d5343523e444904b64d363bf6c9c`.
Runtime revision `1660a62e2aaec23b5517970485dd47196cddca19`
and tested Linux binary SHA-256
`03066cacfcb813e72deff01d4e2df8be8f75301e3cc61c47dd83d2678901bc69`.

A consumer can specify a timeout sequence in `backoff` that replaces
`ack_wait`, selects the entry for the current attempt, and repeats the last
entry once the list ends. The first value appears as `ack_wait` in config;
clearing the list restores ordinary ACK waiting. A positive `max_deliver`
must not be smaller than the list. Progress extends the current attempt
timeout, while ordinary immediate NAK requests retry independently. ACKs
still advance the same durable floor. The native file consumer saves the
delivery attempts and absolute deadline with its existing image.

## Scoped evidence

- [Official nats-py 2.17.0 differential](scored.json): six cases × three rounds.
  All 18 matched pinned Go v2.15.4. On the [previous executable](before.json)
  all six failed with a healthy Go reference. Tests exercise config create
  and update, per-message retry phase and repeated tail, independent in-flight
  messages, SIGKILL recovery, progress + immediate NAK, and max-deliver
  exhaustion with the original record retained.
- [Native snapshot](archive.json): three source→destination tests. An explicit
  attempt to request the existing restricted Go-compatible archive format
  for a scheduled consumer is refused with 10063. Default selection returns
  a clearly native-v1 image in this unsupported portable case. Public restore,
  final ACK and immediate SIGKILL preserve the currently armed deadline and
  delivery attempt, then AckSync advances the ordinary consumer floor.
- 32 JetStream Rust tests. Fixed [baseline](baseline.json) and
  [extension](extended.json) are **132/137**, with the same 132 matched
  observations and the same five failures (four raw-store interoperability
  and ordinary clustered R3 failover). The [guard](guard.json) is not
  interoperability. No accepted formal proof.
- Timing tests assert bounds, not identical host latency. The first
  [reference-only calibration](go-first.json) was not green because its
  upper bound was too narrow for Go's first post-restart pending check;
  [bounded corrected calibration](go-stable.json) preserved a lower
  bound detecting wrong attempt phase. The [first native archive calibration](archive-initial.json)
  used an interval shorter than the chunk transfer itself; final tests use
  a longer interval so an erroneous reset to a fresh full delay would fail.
  Neither calibration is promoted to a scored result.

Scope excludes clustered delivery, portable Go archive interoperability of
these newly supported schedules, exact advisory/monitoring timing, and
all possible config update races. The source and existing file guard outside this branch were not changed. Upstream semantics: [consumer configuration docs](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md),
[pinned upstream implementation](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L6310-L6384),
and [configuration tests](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_consumer_test.go#L1009-L1080).

## Reproduce locally

Use the official Linux amd64 Go v2.15.4 binary
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`,
[the server toolchain](../../README.md#try-it-locally) and Python 3.11+ with nats-py 2.17.0 on disposable stores:

```sh
: "${NATS_GO_ORACLE:?set the exact official reference}"
cargo build --locked
cp target/debug/nats-server target/backoff-candidate
cargo test --locked -p nats-rust-jetstream
python3 -B tests/snapshot/consumer_backoff.py --go "$NATS_GO_ORACLE" \
  --rust target/backoff-candidate --repeat 3 --report target/consumer-backoff-fresh.json
python3 -B tests/snapshot/consumer_backoff_archive.py --rust target/backoff-candidate \
  --repeat 3 --report target/consumer-backoff-archive-fresh.json
# Still returns 1 for the five known parity failures.
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust target/backoff-candidate \
  --out target/backoff-fixed-fresh
python3 -B verification/consumer-backoff/verify.py
```

The last command audits these packaged receipts and source hashes offline
without testing any server. Prior receipt verifiers are tied to their
historical product source. None is a signed attestation.
