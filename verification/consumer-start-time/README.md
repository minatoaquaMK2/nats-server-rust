# Standalone JetStream DeliverByStartTime

Native source revision `3852c6ad6602c275572ac42d2c642c05d75d4f47`, built atop
the [BackOff checkpoint](../consumer-backoff/README.md).
Tested Linux candidate SHA-256
`29a9498ba551cbec969acb9b3e88dd422d75054062bb63e7b52fdf01ac42e9a4`.

Consumer policy `by_start_time` uses an initial inclusive RFC 3339
`opt_start_time` cutoff, retaining nanoseconds and the supplied numeric
offset in configuration. Consumer updates may represent the same instant
with another offset, but cannot change the original instant. Selection
skips records no longer retained and applies ordinary consumer filters.
A timestamp beyond existing history selects the current end. It does
**not** schedule an activation for that future clock time; subsequent
live data can deliver immediately.

## Verified results

- [Before](before.json): the prior executable rejected the six ordinary
  cases while the official Go v2.15.4 controls succeeded.
- [Main wire comparison](scored.json): six cases × three rounds using
  nats-py 2.17.0, all 18 matched. Exact timestamp chooses sequence 2;
  cutoff one nanosecond later selects sequence 3. Filtered retained history,
  malformed/mismatched options, equivalent updated offset, empty and
  populated futures, push, and orderly file-backed durable restart worked.
- [Native archive](archive.json): three dedicated restores after the
  terminal restore receipt and abrupt destination kill. Configured time,
  ACK floor 2 and resumed sequence 3 survive; if portable Go output is
  explicitly requested, the current profile correctly refuses with 10063.
  Default native-v1 output is distinct from a Go archive.
- 34 JetStream crate tests passed. Fixed [baseline](baseline.json) +
  [extension](extended.json) still **132/137**, all previously matched
  observations unchanged. Known gaps are four Go raw-store cases and
  ordinary clustered three-replica failover. [Go-store refusal](guard.json)
  is not interoperability. No accepted formal result for this increment.

The [first Go-only control](go-first.json) was not all green. After an
ordinary message ACK, sending an immediate SIGKILL retained the configured
start time but not the most recent ACK floor. Two small independent
reference probes reproduced floor 2→1 on immediate kill; two graceful
reopens retained 2→2. The [corrected comparison](go-stable.json) explicitly
uses orderly restart. It makes no per-ACK durability claim for the
reference. Abrupt restart after a *terminal archive restore receipt* is
the separate native-only result above.

Primary references: [NATS consumer policy](https://docs.nats.io/nats-concepts/jetstream/consumers),
[pinned Go initial selection](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L6563-L6668),
and [pinned Go update rules](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L2596-L2617).
No public branch changed.

## Reproduction

Use Linux amd64, [the server toolchain](../../README.md#try-it-locally), Python 3.11+ with nats-py 2.17.0,
official v2.15.4 Go executable SHA-256
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`,
and fresh disposable loopback fixture paths:

```sh
: "${NATS_GO_ORACLE:?path to the pinned Go binary}"
cargo build --locked
cp target/debug/nats-server target/start-time-candidate
cargo test --locked -p nats-rust-jetstream
python3 -B tests/snapshot/consumer_start_time.py --go "$NATS_GO_ORACLE" \
  --rust target/start-time-candidate --rounds 3 --report target/start-time-fresh.json
python3 -B tests/snapshot/consumer_start_time_archive.py --rust target/start-time-candidate \
  --rounds 3 --report target/start-time-archive-fresh.json
# This fixed gate intentionally exits 1 while the five known failures remain.
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust target/start-time-candidate \
  --out target/start-time-matrix-fresh
python3 -B verification/consumer-start-time/verify.py
```

The offline verifier checks [receipt](results.json) and source digests
without starting any server. It is not an independent signature or a
formal theorem. Historical verifiers apply to their named source versions.
