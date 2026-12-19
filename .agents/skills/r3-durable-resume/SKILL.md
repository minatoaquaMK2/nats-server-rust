---
name: r3-durable-resume
description: Check independent R3 pull consumer positions and confirmed cold resume when changing JetStream delivery, ACKs, checkpoints, committed replay or client binding. Use TLA+ and the compiled Rust implementation.
---

# R3 durable resume

Each named reader must keep its own delivery history and confirmed ACK floor when the same stores reopen.
Moving either reader onto the other's progress can skip unprocessed messages or deliver already acknowledged messages again.

## Scope and drift

The product sync commit is `bdc7f034f74bc143c6ab19d601677b7e477b4b0d`, tree `7922da25d51b18335a3535b61b9f56a20011aa3b`.
Run `shasum -a 256 -c verification/r3-durable/sync.sha256` at the repo root.
For a Git checkout with this history, inspect `git diff bdc7f034f74bc143c6ab19d601677b7e477b4b0d -- crates/nats-rust-jetstream/src experiments/openraft/src src/replica_ingress.rs src/replica_ingress`.
Review new code paths and untracked changes too. A changed checksum requests review. The runner still checks the current files, including uncommitted bytes.

At each observation, `Pair::observe` checks both `Replica::catalog_info` projections against the original committed INFO applied to a clone at the same logical time. Read-only observations leave the live clock, delivery state and ACK floors unchanged. The `r3-read-latency` skill checks authority, clock skew and concurrent capture separately.

The SIGTERM admission guard in `native.rs` and `native/enrolled.rs` precedes command application. It does not change the serialized command, ACK floor, checkpoint or replay step. This cold model stops only after all replies. Use the separate `r3-leader-transfer` skill for calls overlapping a transfer.

| Step or observation | Code to review |
| --- | --- |
| Start with ORDERS, WORK, AUDIT and five records | `crates/nats-rust-jetstream/src/replica.rs`, `Replica::catalog` and `Replica::apply`. `verification/r3-durable/probe.rs`, `Pair::new` |
| Pull and apply one ACK under the application lock | `experiments/openraft/src/lib.rs`, `Machine::apply`. `crates/nats-rust-jetstream/src/consumer/replicated.rs`, `apply`, `History::deliver` and `History::ack` |
| Independent delivery, both sequence fields, floor, not-yet-delivered and unacknowledged counts | `crates/nats-rust-jetstream/src/consumer.rs`, `Consumer::next`, `ack`, `advance_floor`, `tally` and `info`. `Pair::advance` and `Pair::observe` in the probe |
| Confirm a successful ACK | `src/replica_ingress.rs`, `serve` and `src/replica_ingress/consumer.rs`, `Raw::encode` and `Frame::deliver`. `verification/go-r3-client/client.go`, `run` and `inspect`. The model observes a completed call as a separate step. It assumes successful responses follow application |
| Stop, reopen and bind | `Replica::checkpoint` and `Replica::restore` in `replica.rs`. The SDK driver's `phase` and `cluster` in `verification/go-r3-client/run.py` test the real stop and rebind barriers |
| Disk replay | `experiments/openraft/src/r3/durable.rs`, `Store::open`, `append` and `save_committed`. `experiments/openraft/src/native.rs`, `build`. `Machine::catalog_startup_evidence` in `experiments/openraft/src/lib.rs`. `verification/r3-durable/committed.rs` uses the existing enrolled test helpers in a scratch copy |

## Run

Use Python 3.11+, Rust 1.88.0, cached locked Cargo dependencies, Java 25 and TLA+ tools v1.7.4 (TLC 2.19).
Set `TLA2TOOLS` to the absolute path of the official `tla2tools.jar`. Its SHA-256 must be `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`.
Use `JAVA` for the path to the Java executable when it is off PATH. Start at the repo root.

```sh
result=$(mktemp -d)
python3 -Bu verification/r3-durable/check.py --out "$result/proof"
```

Use `--quick` to check the current source alone during edits. The full command also breaks three temporary product copies one at a time and rebuilds cleanly. Never apply those edits in the checkout.
For the Linux disk check and optional official client evidence, follow `verification/r3-durable/README.md`. Read every model result with pstack `/statechart`, including intentional failures. Each case has the spec, populated observations, config and labelled view in its own directory. Read the shortest path and compare it step by step with `replay.ndjson`.

## Interpret

The five-message bound has two independent readers. Each may pull one item, apply its ACK and observe completion, then repeat. A stop is allowed only after all replies. Each model application corresponds to one serialized Rust command. Client observations and restart barriers are abstractions. Time is fixed after setup. Application images must agree at every merge. Distinct delivery orders that do not merge invalidate this reduction.

A valid clean run explores 328 states and exactly 589 labelled transitions. Check the clean and restored rows match. The three controls must break `DeliveryOrder` on counting an outstanding delivery as backlog, `AckPosition` on moving a floor before ACK, and `ColdResume` on copying a different reader's progress during restore. A failure to build a control, an empty graph, a skipped test or a missing dependency is inconclusive.

If the current code fails, preserve its log and shortest path. Check the actual Rust replay and the SDK receipts separately. If a model step cannot be reproduced, examine the state mapping, clock and atomic boundaries before claiming a product defect. If reproduced, report the exact first divergent field and action. Keep product code and acceptance expectations unchanged during verification. For an intentional semantic change, update the contract and the model together, redo controls, disk replay and live comparison, then refresh the sync records only after confirming the new commit's behavior. Use `/maintain-formal-verification-skill` to reconcile drift.

This check excludes elections, lost replies, delivery expiration, retry, deletion, other retention policies, transport ordering, concurrent processes writing one store and abrupt crashes. No liveness or whole-broker guarantee follows from the bounded result.
