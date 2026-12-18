# JetStream R3 graceful failover: three distinct profiles

The fixed `parity/topology_cases.py` `replicas.failover` fixture remains a
required comparison. This separate profile runs the same service-level flow
through a released client with opt-in Rust consensus and also detects the
ordinary Rust startup gap. It does not reclassify the fixed case.

| Profile | Bootstrap | Evidence required |
|---|---|---|
| Pinned stock Go v2.15.4 | Normal NATS cluster routes, three separate JetStream stores | Actual stream leader and two current followers through public Stream INFO; SIGTERM exit 0; another public leader and valid read/write results |
| Ordinary Rust at the standalone target | Same ordinary route and JetStream configuration as the Go control | All three startups return 1 for the specific unsupported combined route/JetStream profile |
| Detached Rust OpenRaft v0.10.2 | Three pinned keyed loopback peers, a credentialed application account, and one private deployment manifest per node | All three applied Engine checkpoints hold message 1; both survivors record a new committed vote in a higher term after SIGTERM; public client read/write still matches the Go operation sequence |

No production account, network or store is read; the scripts create temporary
directories and ephemeral loopback ports. No publish is retried. The
before/after PubAcks, earlier and later message bytes and headers, and the
final file R3 stream configuration and sequence state must match exactly.
The Go bootstrap only repeats the same named CREATE for a temporary startup
response while the metadata group converges. The receivers are tied to their
specific loopback endpoint; there is no client auto-reconnect to mask a
broker replacement. An arbitrary default startup failure does not count as
the known gap. A successful normal default startup invalidates this gap
check and calls for a run of the original fixed differential case.

## Reproduce

The normal Rust binary can be built at this checkout using its regular
no-feature Cargo build. The OpenRaft executable and key generator must be
built from the separately archived native experiment whose ZIP SHA-256 is
`e27373dbfce339224fd3469ac3933b14f755d8ca5013ff7af1557b1360c8be93`.
Check its `SHA256SUMS` before building. The OpenRaft commit cached from
upstream is `949610b8add14d9509fcdfa52089da21144272d4`. From that
archive with Rust 1.100.1 and all required dependencies already present:

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 cargo build --offline --locked \
  --features openraft-native-lab --bin nats-server --example raft_lab_keypair
```

Then use the [specialized verification entry point](../README.md) with Python
3.11+ and nats-py 2.17.0. It does not download inputs, start external systems,
modify the default configuration, or enable the experiment by itself. This
profile pins the exact official Linux x86-64 Go release binary SHA-256; the
two independently built Rust executable digests and key generator digest
are recorded in its report.

## Why the default remains unsupported

The recovered opt-in design is not a drop-in use of the supported
`cluster {}` directive: its `LabConfig::validate` rejects that directive and
other topologies, binds private RPC to pinned keys, and limits use to one
credentialed JetStream account. The latest standalone broker has no
OpenRaft adapter or reply-origin machinery, and deliberately rejects routes
with JetStream at startup. Applying the historical broker delta does not
apply cleanly (including Cargo.lock, broker/lib, storage guard and Engine;
the old `raft_lab.rs` baseline is absent). It is not a small config-only
feature restoration. The old layout's static voters cannot safely be
inferred from normal route URLs.

The next implementation increment is to port the smallest private
broker/Engine boundary under an opt-in feature against the current tree:
explicit authenticated fixed-member bootstrap; existing broker account and
reply routing preserved; no Go route or storage promise. Then expose
per-stream identity and leader/current-replica observations from real
consensus and applied state. A local matched Raft log index alone is not a
remote application watermark. Only then test an explicitly designed
normal-cluster configuration path and the **unchanged** fixed case with
ordinary startup, public topology, and a real leader failure; no default
switch before the full differential suite. The
[NATS R3 contract](https://docs.nats.io/learn/clustering/replication-and-r3)
and [OpenRaft metrics documentation](https://docs.rs/openraft/latest/openraft/metrics/struct.RaftMetrics.html)
distinguish the stream group and applied vs replicated state.

## Cold replay at this checkpoint

- [Client-flow report](cold-comparison.json) and [runner verdict](runner-verdict.json):
  3/3 complete cold rounds, both stock Go and explicit OpenRaft. The cold
  replay elected NODE3 after NODE1 stopped, in a higher term each time.
  The new Rust build was made from the recovered archive, not from the
  historical 0606eeb2 executable. Default ordinary startup was rejected
  for the expected reason by all nine Rust subprocesses.
- [Unchanged fixed case](fixed-comparison.json): the stock Go leader was
  replaced and the current ordinary Rust binary returned the precise
  startup refusal. Verdict: `CANDIDATE_ERROR`, not `MATCH`. No claim about
  re-running the entire fixed panel for this test-only change.
- [Negative harness control](missing-opt-in-redacted.json): supplying the
  ordinary Rust executable in place of the opt-in broker did not pass.
  Both stock controls completed, but the opt-in phase had no persisted
  committed election. Only the throwaway path has been redacted; these
  were ordinary loopback processes, not deliberate malformed inputs.
- [Build and input manifest](manifest.json): from this worktree,
  `sha256sum -c verification/specialized/replica-failover/SHA256SUMS`
  checks archived evidence and test bytes. Run the live profile above
  for future changes; the static reports are not its inputs.
