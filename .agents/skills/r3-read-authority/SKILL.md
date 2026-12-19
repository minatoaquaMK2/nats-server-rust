---
name: r3-read-authority
description: Check the validity interval of fixed R3 StreamInfo and ConsumerInfo, delayed quorum observations, demotion, pause, restart and sharing a confirmation across pending reads. Use when changing admission, routing, leader epochs, ReadIndex policy or OpenRaft.
---

# R3 read authority

Start in the repository root. Read `verification/r3-read-authority/CONTRACT.md`
and `REUSE.md`. Preserve healthy SDK state and the Rust minority refusal rule.
Treat Go's leaderless stream projection as an observed difference. Scope is
one stable three-voter group for Rust. Never infer a common leader for Go.

## Synchronize the model

The reviewed product revision is `87a2bd963789863b6d0b7c189b496e9d8440669a`,
tree `df07dc0935ac531fa62e5b2c782eda0dbfb7b04f`. Run both source manifests
below. Review unstaged, staged and untracked changes and the product diff from
that revision when the commit exists locally. The Go oracle checks hashes and
the queue probe checks the pinned OpenRaft revision and source hashes. Stop
trusting a pass when a guard or its callers change. Use pstack
`/maintain-formal-verification-skill` to resynchronize the model and controls.

```sh
s=verification/r3-read-authority
shasum -a 256 -c verification/r3-read-latency/sync.sha256
shasum -a 256 -c "$s/sync.sha256"
git status --short
git diff 87a2bd963789863b6d0b7c189b496e9d8440669a -- src crates distribution experiments Cargo.toml Cargo.lock
```

## Exercise the real guards

Use the pinned prerequisites in `verification/r3-read-authority/README.md` and
a fresh output directory outside the checkout. Use Java 25, TLA+ tools 1.7.4
and locked Rust 1.88.0. Use a disposable non-root Linux guest for release
evidence. Run one full pass serially. A quick pass omits the deliberate
failures and cannot establish restoration.

```sh
dir=$(mktemp -d)
python3 -Bu "$s/formal.py" "$dir/formal"
python3 -Bu "$s/oracle.py" "$GO_SRC" "$dir/oracle"
```

For the complete suite including the official SDK, stock binary, diagnostic
and independent receipt checks, run `bash "$s/check.sh" "$GO_SRC" "$dir/full" 1`.
A live failure stays in the record. Keep every individual time-out, even
when subsequent queries succeed.

An empirical partition claim also requires the separate four-guest switch
test in `verification/r3-read-authority/SWITCH.md`. Preserve ordinary SDK
requests, original TLS sessions, majority PubAck and AckSync boundaries, old
node responses, healing and per-link counters. Never substitute SIGSTOP for
an actual link cut. Rescore the raw receipts with `test_switch.py`.

| Model | Concrete mapping | Clean states / distinct labeled transitions |
| --- | --- | --- |
| Window | Pinned `server/raft.go` in `Processed`, `runAsLeader` and `lostQuorumLocked`. `jetstream_cluster.go` distinguishes a missing leader. `jetstream_api.go` selects stream or consumer replies. `oracle/authority_test.go` checks production predicates on a controlled clock | 110 / 160 |
| Authority | `src/replica_ingress.rs::serve`, `experiments/openraft/src/native/enrolled.rs::submit_local` and `r3/metadata.rs::Query::{read,here}`. `r3/transport.rs::read_index` waits for the current term and application. `r3/metadata/decision.rs` is compiled into RustRows by the existing probe. See the sibling `r3-read-latency` skill for forwarding and peer progress | 1,375 / 3,055 |
| Voters | `queue.rs` calls `proposer/leader.rs::update_clock` and `last_quorum_acked_stamp` on the actual three-voter membership. `VoterRows` feeds the model. Higher-term promises, cuts, delayed delivery and election completion are environment actions | 981 / 3,422 |
| Reuse | `core/raft_core.rs::handle_get_linearizer` captures each threshold. `core/linearizable_read/pending_read_queue.rs::drain_satisfied` releases eligible entries. `raft/linearizable_read/linearize_state.rs` retains individual readiness. `queue.rs` emits QueueRows using those implementations | 631 / 1,309 |

Use pstack `/statechart` to read **every** clean, negative and restored
directory under the four model names. Each contains the matching model,
config, generated tables when needed, and an English view. Keep charts in
separate output directories. Check the report even if the chart budget omits the
full drawing. Compare shortest violating paths to `replay.json`, and review
`witnesses.json` and the clean and restored graph hashes. Exit 1 is expected
only for the declared controls. A skipped rule or tool error is inconclusive.

## Evidence boundary

Require 18 distinct negative runs from `formal.py`. The Go claims and
instantaneous cutoff are deliberately overstrong. The local flag, frozen
cache, reply-time, shared floor, serial cache and unrestricted single-flight
variants are counterfactual. The quorum, lag, voter, final-view and equality
controls modify executable code in disposable copies. Require the native
ingress test to notice a lost rejection boundary and the queue test to notice
a non-strict threshold. Restore and recheck each one. Never weaken the clean
config to force a pass.

For a joint claim run `history.py FORMAL_DIR SWITCH_DIR` against completed
experiments as described in `SWITCH.md`. Check the observed order of the
cut, change of leadership, completed update and later invocation against
the `stale-flag` counterexample and the full clean graph before healing.
Do not equate an observed event order with proof of a server's internal
choice of branch.

The models assume correct consensus and authenticated sessions. They explore
one lost leadership, a fixed roster, a bounded partition/pause and two
registrations with selected log positions. They establish neither unbounded
liveness nor general Raft correctness. Use `r3-leader-transfer` for admission
during handoff and `r3-durable-resume` for replay of durable state. Do not
extend the INFO proof to a mutation or to an untested scheduler.
