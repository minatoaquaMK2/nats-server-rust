# Read authority in fixed R3 JetStream

Read [the INFO contract](CONTRACT.md) before [the reuse argument](REUSE.md).
This is a verification suite. No broker switches, load-time hooks, persistent
certificates or alternate production builds are added.

## Run

Use a disposable non-root Linux guest with procfs and loopback. Install
Python 3.11+, Git, GNU tar, standard coreutils, Go 1.27.5, Rust 1.88.0, Java 25
and TLA+ tools v1.7.4 (TLC 2.19). Use an offline cache for all locked crates,
including the Git checkout of OpenRaft at
`949610b8add14d9509fcdfa52089da21144272d4`. Set `GO_SRC` to a pristine local
Go server v2.15.4 at `0045630c9d65e23d6173642b071d4c5d78d0de87` with its
modules cached, including nats.go v1.55.0. Set `TLA2TOOLS` to the absolute jar
path with SHA-256
`936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`.
Set `JAVA` to the Java executable if needed. No live servers, credentials,
network downloads or real stores are required. Use enough temporary disk for
several independent builds. Run at the root, serially.

```sh
dir=$(mktemp -d)
s=verification/r3-read-authority
bash "$s/check.sh" "$GO_SRC" "$dir/full" 3
```

The last argument specifies independent repetitions of the paired pause and
cold scenarios. The default is one. Each run starts eight fresh clusters in
sequence and takes about eight minutes on the test guest. Builds, models and
diagnostics add time. The runner rejects reused output and preserves failure
logs. The model and receipt checks can also run separately.

```sh
python3 -Bu "$s/oracle.py" "$GO_SRC" "$dir/timers"
python3 -Bu "$s/formal.py" "$dir/models"
python3 -Bu "$s/score.py" "$dir/full/live"
python3 -Bu "$s/test_receipts.py" "$dir/full/live" "$dir/full/diagnostic"
```

The model-only path still builds Rust code. Its `--quick` flag checks the
unmodified code once and omits the negative and restoration passes. For a
Linux release claim use the full command. For formal review follow the
[project skill](../../.agents/skills/r3-read-authority/SKILL.md) with pstack
`/statechart` on every model outcome. A chart size limit does not reduce the
TLC check. The action-labelled DOT graphs are always retained.

For actual link loss while all processes and original TLS sessions stay
alive, see [the four-guest experiment](SWITCH.md). It requires the private
multi-VM fixture and has an independent command and result. The loopback
suite does not imply a pass for that environment.

## What is checked

* `oracle.py` adds one test through Go's overlay in a temporary invocation.
  It excludes upstream test initializers that change the production timers.
  The real server build never uses that overlay. Controlled-clock tests cover
  exact cutoffs, queue and scale-up deferrals, the processed signal and the
  separate leaderless startup predicate.
* `live.py` uses the existing three-node configs, isolated temporary stores
  and `-c server.conf`. Go adds loopback-only HTTP monitoring for `/raftz`.
  The official SDK makes exactly one request per measured INFO, pinned to a
  single server without reconnect. Record leader identities independently.
  Each minority series pauses two processes, confirms their stopped states,
  samples both APIs, runs 16 simultaneous readers, then resumes both peers.
  The Go series records 25 independent observations per API with 400 ms
  deadlines. Rust uses four with 4.5 s deadlines to observe explicit refusal.
  These are behavior checks, not a cross-language latency benchmark.
* `resume` suspends the old stream leader while the other two elect, publish
  sequence 2 and confirm the first delivery with AckSync. The old process is
  resumed. `cold` uses a normal SIGTERM and restarts that node on the same
  directory after the other two advance. Cold recovery uses fresh SDK
  sessions. For both, check all three endpoints, unchanged creation times,
  sequence 2, ACK floor 1 and one remaining message. Waits separate stages,
  never replace a failed observation. The original connection on a live
  broker is checked within each phase. Process suspension is distinct from
  packet loss, a cold process and an independent machine failure.
* `formal.py` runs the four bounded models, replays compiled tables and
  guards, and compares restored graphs. The true/false results for the Rust
  broker guards come from compiling the original `metadata/decision.rs`
  with the existing probe. `queue.rs` runs against the pinned OpenRaft leader
  and pending queue with this broker's actual type configuration. It tests
  equal-time ordering, overlapping floors, lower delayed acknowledgements,
  deadline order, dropped receivers and role loss. It also exercises every
  prefix of sixteen pending reads plus a late reader for either remote voter,
  with per-reader application floors and new replication streams on re-election.
  `ingress.rs` polls the real
  worker to check FIFO serialization and rejection of a pending batch. Neither
  probe needs a child broker.
* `diagnose.py` runs the same SDK schedule against Go, unmodified Rust and
  a disposable trace build. Compare two serial waves, three same-server
  bursts and three bursts distributed across the three origins, each with
  16 connections and alternating API calls. Get all positions and check each
  request count before interpreting the trace. Only the trace build reports
  queue and transport counts. Use `summary.json` and the server stderr logs.
* `score.py` and `test_receipts.py` independently replay process, SDK,
  role and queue evidence, including deliberately damaged in-memory copies.
  A timeout counts separately from 503/10008. Losing a probe, changing an
  endpoint or accepting a minority reply invalidates the relevant Rust gate.

## Read the counts conservatively

An immediate broadcast creates a heartbeat round with a possible send to
each other voter. For each such round in a wave, the trace counts the
per-peer workers that actually take it, including dispatches after the last
INFO if they belong to that round. Both workers must subsequently advance
past the final measured round. A worker can skip an event in favor of a
newer one. Route enqueues are counted separately inside the INFO window,
including background work. These are neither TCP packet counts nor a claim
about elapsed time. Each frame still passes through the usual codec.

The leader trace brackets INFO ReadIndex calls on one ordered stderr stream.
For N successful INFOs, if K distinct queue drains cover their window,
at least max(0, N − K) callers shared a drain with another INFO. Count any
extra monitor releases against this lower bound. The diagnostic requires a
positive witness with no extra releases. Lack of such a witness is
inconclusive and returns nonzero. Do not replace that sample with a retry.

The clean release is built directly with `--locked --offline`. To observe
private dependency code, `dependency.py` uses `git archive` on the local
pin and a Cargo path patch in scratch. The scratch locks omit only the
matching Git source URI lines as required for a path source. Cargo builds
with `--locked --offline`. The actual release source, dependency cache sources
and repository lockfiles stay unchanged. Every injected diagnostic line is
recorded in `instrumentation.patch`. Instrumentation can affect scheduling.
The timing windows here cannot be compared to the serial first-read profiler.
