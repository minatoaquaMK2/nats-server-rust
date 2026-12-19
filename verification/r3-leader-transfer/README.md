# SIGTERM on a fixed R3 leader

The Linux CLI keeps its authenticated routes and Raft core alive for one transfer attempt. The three-second budget is inside the existing eight-second stop deadline. Enrollment, SIGINT and follower shutdown skip the handoff. A failed attempt produces a warning and shutdown continues.

The leader stops admitting local submissions and asks both surviving voters to drain. A fair read permit spans each already admitted operation, including its fresh quorum check. Incoming Raft RPCs and forwards keep running. Both peers must have applied the final log entry before the current leader asks OpenRaft to transfer to the first other voter in the ordered roster. Both followers receive the lease release. Only the selected voter is asked to campaign.

On a paused peer, a new call waits for an applied newer term before its first normal quorum check. Expiry fails a waiting call. The pause cannot grant a read or ACK. A successful transfer requires the selected voter in a higher term with a later applied index, a fresh ReadIndex, evidence from the other survivor that it applied that term's entry, and a stable final view on the outgoing process. The request path has no handoff retry. The peers must all support the new routed messages. Loss of a voter, a missed deadline, a crash, network faults and clients connected to the exiting process can still cause errors.

The [metadata check](../r3-read-latency/README.md) covers the subsequent read. It holds the handoff permit during a fresh leader ReadIndex. Optional applied progress in a heartbeat is only used for the replica status list. Transfer completion still needs its own proof.

## Reproduce

Use an isolated, non-root Linux environment with loopback, procfs access to the test processes, Bash, Python 3.11+, Rust 1.88.0 and locked Cargo caches. Use Go 1.27.5 with the pristine Go server v2.15.4 source `0045630c9d65e23d6173642b071d4c5d78d0de87` at `GO_SRC`. The reference and official nats.go v1.55.0 client are test dependencies. For uncached Go modules, use the preparation step in [the original SDK test](../go-r3-failover/README.md). The live run is offline.

Set `TLA2TOOLS` to the absolute path of TLA+ tools v1.7.4 (TLC 2.19), SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`. Use Java 25 on PATH or set `JAVA` to its executable. Start in the project root.

```sh
lab=$(mktemp -d)
export CARGO_TARGET_DIR="$lab/target"
bash verification/r3-leader-transfer/run.sh "$GO_SRC" "$lab/result"
```

The runner checks source hashes, tests the scorer, exercises Rust admission, transfer and cancellation, runs the model with controls, builds the default release binary and invokes the unchanged dual-consumer comparison for six pairs. A failure stops the run and preserves its logs. Use a new output directory per run.

* The strict scorer recomputes the original result from raw inputs. It requires zero Rust read errors, no converging sample at `elected`, all three first leaders in agreement, a successful transfer record on the old PID before its clean exit, and the same successor in the SDK. It reports Go errors separately. Valid membership convergence while a voter rejoins is recorded separately from read errors.
* The SDK test holds the original socket on one survivor, alternating the follower selection across pairs. WORK and AUDIT must remain at 2 and 1 across SIGTERM, synchronously ACK 3 and 2, and still have those positions after rejoin and a full restart on the original stores. It does not exercise reconnection.
* An extra test starts two independent single calls between the start and confirmation log timestamps. One surviving connection reads stream information and the other publishes once with `nats.RetryAttempts(0)`. Check the one PubAck, the resulting count and the sequence. Separate tests stop before enrollment, with one peer down and with one peer paused. They require a clean, unforced exit within eight seconds and actual client and route port reuse.

To rescore without any running processes or to run only a single part, use the following commands.

```sh
suite=verification/r3-leader-transfer
python3 -Bu "$suite/audit.py" "$lab/result/live" --rounds 6
python3 -Bu "$suite/window.py" "$GO_SRC" "$CARGO_TARGET_DIR/release/nats-server" "$lab/windows"
python3 -Bu "$suite/check.py" --out "$lab/model"
```

## Model and controls

`Handoff.tla` interleaves one possible call and one transfer. The compiled Rust decisions in `probe.rs` supply 11 plan cases, six election observations, all eight barrier combinations, 12 final views and five admission observations. The model reads the two deadlines from the CLI. The checker verifies all 13 actions, the possible completion and refusal outcomes, and a clock and cancellation edge at every active state. Actual lock ordering and clock cancellation are covered separately by Rust tests. The model assumes the timer advances and treats a metrics snapshot as one observation. It abstracts the network, internal OpenRaft state, storage, process scheduling, service after the handoff decision and simultaneous independent transfers.

| Rule | Edit in an isolated product copy | Failure |
| --- | --- | --- |
| BothApplied | Ignore the second applied result | Queue with a missing survivor |
| NewTerm | Accept the same term | Certify a stale election |
| SurvivorQuorum | Ignore the third voter's applied result | Rely on the outgoing voter for the majority |
| StillCurrent | Drop the last term comparison | Report completion after another election |
| WaitBeforeSubmit | Admit in the original term | Race an old leader that has released its lease |
| TransferBound | Allow four seconds | Leave less than five seconds for teardown |

Read every result using pstack `/statechart`. The [project skill](../../.agents/skills/r3-leader-transfer/SKILL.md) maps model boundaries to code. The clean and restored results must agree. Each broken variant must produce the intended shortest path and a Rust decision replay. The cold durable checks remain a [separate model](../r3-durable/README.md).
