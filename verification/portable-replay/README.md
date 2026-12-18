# Portable JetStream ReplayOriginal archives

Stock Go and native Rust can exchange the supported public
`STREAM.SNAPSHOT`/`STREAM.RESTORE` archive of a ReplayOriginal durable.
The durable delivered position, ACK floor and outstanding unacknowledged
delivery state carry across. The destination starts timing anew for the
first unread record and paces the remaining archive by the stored message
timestamps. The archive does not carry the old reply inbox, an in-memory
selected delivery, or a scheduled wall-clock wake.

The archive's stream high-water mark defines restored history, not the
old consumer's creation-time boundary. In the fixture, record 4 is
published only after the source consumer started, yet it is in the
archive and follows record 3 at the preserved historical interval.
After an ordinary 404 empty pull confirms catch-up, records 5 and 6 are
live and arrive without the historical delay. Record 2 remains pending
while the reader confirms newer messages; the ACK floor stays at 1.
Reading the restored server both before and after a cold restart
preserves these observable properties.

The scope is a single-server limits-retention, non-expiring file stream
under the existing portable archive bounds, with an unfiltered
DeliverAll explicit pull durable. ReplayOriginal combined with BackOff,
an explicit PAUSE, other delivery modes, and clustered/Raft transfers
are not part of this portable profile. Nothing in the public archive
path opens another engine's raw message or consumer-state files.
Mixed live/history races inside one pull are not characterized here.
Claims about historical pacing allow bounded scheduler latency; this is
not an exact-clock benchmark.

Reference: [pinned Go's startup replay boundary and waiter transition](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L5534-L5573)
and [delivery pacing](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/consumer.go#L5702-L5778).

## Re-run with unmodified nats-py 2.17.0

Use the official v2.15.4 Linux amd64 executable matching
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`.

```sh
cargo build --locked --bin nats-server
python3 -B -O verification/check.py --track archive \
  --only archive-replay-portable --only archive-replay-running \
  --go "$NATS_GO_ORACLE" --rust target/debug/nats-server \
  --out target/replay-portable-fresh
python3 -B verification/check.py --rust target/debug/nats-server \
  --out target/replay-quick-fresh
```

The two registered checks use the same real-client assertions with a
running restored destination and with a destination killed immediately
after the terminal restore ACK and restarted. Each covers Go→Go,
Go→Rust, Rust→Go, Rust→Rust with default Go format and explicit native-v1.
An independent Rust regression exercises a selected but unsent replay
message and verifies it becomes a fresh pull from the imported cursor,
not a copied transient request. The inherited explicit native-v1
regression remains a separate check.

## Evidence

- Independent controls: [Go restart 3/3](go-restart.json),
  [running Go 2/2](go-running.json). The [old Rust candidate](before.json)
  still supported native-v1, but rejected both mixed directions and did
  not select a Go archive by default.
- On the exact new binary: [first 5](first.json), [restarted 5](portable.json),
  and [running 5](running.json). The [merged gate](merged.json) includes
  fresh Cargo, native wire, ordinary ReplayOriginal, replay precision,
  previous portable BackOff, and prior portable/native archive checks.
- [Baseline 83](baseline.json) plus [extension 54](extended.json) retain
  the same 132 matches and five incompatible raw-store/R3 cases.
  [The store guard check](guard.json) is not raw-store compatibility.

Use `python3 -B -O verification/portable-replay/verify.py` to audit these
saved receipts. That audit checks source and report hashes, topology
inventory and observed semantics. It is neither the live test nor a
formal proof.
