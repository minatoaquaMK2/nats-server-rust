---
name: r3-read-latency
description: Check enrolled R3 Stream INFO and Consumer INFO when changing admission, leader reads, membership, the applied image, route progress or failover timing. Runs compiled Rust guards through TLA+ and checks the original nats.go pairs.
---

# R3 metadata after a transfer

A successful metadata reply must follow a fresh majority check on the same leader and include only a committed image at or beyond that read. Advertising a peer as current requires evidence through the exact returned position. A stale or mismatched response could mislead a reader about delivered messages, confirmed ACKs or replica progress.

## Coverage

The product sync commit is `bdc7f034f74bc143c6ab19d601677b7e477b4b0d` with tree `7922da25d51b18335a3535b61b9f56a20011aa3b`. From the root check `shasum -a 256 -c verification/r3-read-latency/sync.sha256`, inspect `git diff bdc7f034f74bc143c6ab19d601677b7e477b4b0d -- Cargo.toml Cargo.lock src crates distribution experiments/openraft` and include untracked changes. Review what each changed path does before trusting a pass. Use pstack `/maintain-formal-verification-skill` for drift.

Paths in this table are under `experiments/openraft/src` unless otherwise noted.

| Boundary | Code to inspect | Check |
| --- | --- | --- |
| Select an INFO after admission | `native/enrolled.rs` in `Client::submit_local`, `r3/metadata.rs` in `Query::from_command` and `read` | Rust classification tests exclude GET and mutations. The separate `r3-leader-transfer` skill checks the admission guard |
| Barrier | `r3/transport.rs` in `enrolled_target`, `read_index` and `handle`. `r3/metadata.rs` in `identify` and `here` | Fresh ReadIndex and voter view. `Leader::authorize` rejects an absent barrier, obsolete term or changed leader |
| Advance and Capture | `lib.rs` in `Machine::apply` and `catalog_info`. `r3/checkpoint.rs` in `membership`. `crates/nats-rust-jetstream/src/replica.rs` in `Replica::catalog_info` | `Position::covered_by` checks the applied index, term and roster. The machine test interleaves 20 writes and 80 reads under the lock and reopens the checkpoint |
| Check and Applied | `r3/metadata/progress.rs` in `observed`, `decode`, `Reports::record` and `reported`. `r3/route_rpc.rs` in `Bus::call` and `current`. `r3/transport.rs` in `cluster_view` | `Position::reported_by` checks issue order, session and applied position. Missing evidence leads to one Applied inquiry for that peer. A negative result leaves it noncurrent |
| Finish and Receive | `Query::here` and `Query::read` call `Leader::finish` at the leader and again on a forwarding voter | Reject an obsolete final view |
| Reply and time | `crates/nats-rust-jetstream/src/consumer/replicated.rs` in `info`, `stream.rs` in `expire` and the old `Replica::apply` | Compare against the logged projection on a clone. Checkpoint bytes, acknowledgment holes and duplicate IDs across a clock step are native tests. Use `r3-durable-resume` for confirmed cold positions |

## Run and read

Use Python 3.11+, Rust 1.88.0, Java 25 and TLA+ tools v1.7.4 (TLC 2.19). Set `TLA2TOOLS` to the absolute JAR path with SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`. Set `JAVA` if Java is off PATH. From the root run the following checks.

```sh
out=$(mktemp -d)
suite=verification/r3-read-latency
python3 -Bu "$suite/check.py" --out "$out/model"
python3 -B "$suite/test_graph.py" "$out/model"
python3 -Bu "$suite/test_logic.py" --out "$out/controls"
```

The first command compiles the actual `r3/metadata/decision.rs` beside `probe.rs` and exports 31 results to TLC. Use `--quick` for a clean pass alone while editing. The second command requires the full graph pair. The third uses disposable Linux copies with locked, cached Cargo dependencies. Run the [unchanged live protocol comparison and disk checks](../../../verification/r3-read-latency/README.md) separately. Require the original connection, first response and successful ACKs. Keep diagnostic copies out of release timings.

Read **every** clean, broken and restored result using pstack `/statechart`. In each output directory containing `Metadata.tla`, run the installed skill's `scripts/statechart Metadata.tla --config Metadata.cfg --view view.mjs --out NEW_EXTERNAL_DIR`. Check the rule list, shortest traces and `replay.json` against the source. Require 486 reachable states and 841 distinct transitions in each clean graph, identical after restoration. The full run must catch all ten specified Rust controls, including a missing majority, replaced route, earlier request and changed leader at reply time. Reject loss of any expected successor even if all safety invariants pass.

The model covers one admitted direct or forwarded request, one possible concurrent advance, one peer and stable or changed views at the final checks. It assumes OpenRaft implements a fresh quorum barrier, the roster is fixed, the route binds replies to their sender, and a sample reflects a committed application. It does not prove consensus, timing, IO, cryptography or liveness. The graph ends at reply or refusal. For example, a leader can read index 9, capture position 10 after a write and see a peer at 9. Marking that peer current would overstate its progress. The stale-peer control must expose this mistake.

For a new failure keep the input hashes, first failing steps, graph and original logs. Reproduce the decision in Rust. Fix a mismatch in the harness at its source. Report a reachable product failure without relaxing invariants. After intentional edits update the mapping, bounds and controls, rerun every affected gate and update the sync point only for checks that ran successfully.
