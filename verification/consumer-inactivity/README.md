# JetStream pull consumer inactivity

A pull consumer with a positive `inactive_threshold` must not lose its
durable while a reader can still legitimately process a delivered record.
The idle grace starts no earlier than the latest pending ACK deadline.
A confirmed ACK removes that pending window and becomes fresh activity.
Similarly, a live pull protects the consumer, and a normal 408 pull
expiration counts as activity at the request's recorded deadline, not at
a later broker tick. The pull timer includes the reference's bounded
jitter; it never makes the configured grace shorter. Public or native
archive admission rules and the durable storage schema are unchanged.

The comparison uses file streams with ordinary explicit-ACK pull
durables, including an unacknowledged finite-attempt delivery. It checks
that cleanup durably removes the idle consumer but does not alter retained
stream records or a separate durable. It does not claim exact fire times
or characterize process outages before cleanup, the overdue redelivery
queue with no demand, BackOff plus inactivity, cluster/leaf interest,
push inactivity, or deletion advisories.

Reference: [NATS pull consumers](https://docs.nats.io/learn/jetstream/pull-consumers)
and pinned Go v2.15.4 [idle deletion and pending-ACK horizon](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L2134-L2205)
and [timed-out pull activity](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L4384-L4393).

## Reproduce

Use [the server toolchain](../../README.md#try-it-locally), unchanged nats-py 2.17.0, and the official Linux amd64
Go binary with SHA-256
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`.
Tests create their own loopback brokers and disposable file streams.

```sh
cargo build --locked --bin nats-server
python3 -B -O verification/check.py --track clients --only consumer-inactivity \
  --go "$NATS_GO_ORACLE" --rust target/debug/nats-server \
  --rounds 3 --out target/inactivity-fresh
```

## Verification

- [6 official Go controls](go-controls.json) calibrated the three
  behaviors. [Prior-source executable](before.json) was built from
  sealed `a4ea80c` and failed all three on the expected early cleanup.
  Its SHA differs from the prior archived release-path build used in the
  fixed-panel comparison; the underlying source baseline is the same.
- [9 real-client comparisons](scored.json) plus
  [3 checks run by the registered runner](registered.json).
  Synthetic source-regression tests cover the exact boundary without
  sleeping. [Merged quick and adjacent gates](merged.json) contain the
  locked Cargo run, Core smoke, BackOff, pull caps, ReplayOriginal,
  and the existing public portable snapshot check.
- The [83 case baseline](baseline.json), [54 case extension](extended.json),
  and [explicit raw-store guard](guard.json) still identify the five known
  raw-store/R3 differences. The 132 matched projections are unchanged.

Run `python3 -B -O verification/consumer-inactivity/verify.py` to check
the packaged source/report hashes and observations. It does not execute
either server and is not formal proof.
