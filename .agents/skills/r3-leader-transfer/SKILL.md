---
name: r3-leader-transfer
description: Check the Rust fixed R3 leader handoff when changing SIGTERM, broker shutdown, OpenRaft transport, proposal admission, leader observations or quorum checks. Runs actual Rust decisions through TLA+ and checks nats.go on Linux.
---

# R3 leader transfer

An orderly leader may report a completed handoff only after the selected successor commits a new term and the other survivor applies its entry. Reporting success earlier can leave clients with an unavailable majority. Calls held by the handoff must see an applied new term before their first normal quorum check. Waiting on a failed transfer must leave time for teardown.

On the enrolled path, `Client::submit_local` holds the admission permit across `metadata::Query::read`. That request performs its own fresh ReadIndex on the leader. Applied positions carried in heartbeat replies only inform the replica list. They do not satisfy the handoff proof. Run the `r3-read-latency` skill for the post-admission checks.

## Coverage

Product sync commit `bdc7f034f74bc143c6ab19d601677b7e477b4b0d` has tree `7922da25d51b18335a3535b61b9f56a20011aa3b`.
From the root use `shasum -a 256 -c verification/r3-leader-transfer/sync.sha256`. Inspect `git diff bdc7f034f74bc143c6ab19d601677b7e477b4b0d -- src distribution/clustered/src experiments/openraft` in a checkout with this history. Include new and untracked files. A hash change requests review. The model runner uses the current bytes even on drift.

| Boundary | Product files and functions | Evidence |
| --- | --- | --- |
| Initiate or bypass | `src/lib.rs`, `shutdown_signal`, `run_cli_inner`, `before_stop`, `CliReplica::with_leader_transfer`. `distribution/clustered/src/local.rs`, `prepare` and `serve`. `pinned.rs`, `prepare` and `private` | Both CLI timeout constants in the probe. Virtual time, cancellation and stop paths in `cli_tests` |
| Drain and admission | `experiments/openraft/src/native.rs`, `Client::submit` and `submit_admitted`. `native/enrolled.rs`, `submit_local`. Under `src/r3` of the same crate, `handoff/admission.rs`, `Admission::prepare` and `enter`. `handoff.rs`, `admit` and `prepare` | Read permit spans a call. Write permit serializes a drain. Waiting is a separate action before any new quorum check. Rust polls both sides of this lock in `handoff/tests.rs` |
| Dispatch and campaign | `r3/transport.rs`, `ClientPeer::transfer_leader` and `handle`. `r3/route_rpc.rs`, `Bus::attach` and `owned_by`. `r3/handoff.rs`, `view`, `source`, `transfer`, `receive` and `accepts` | One metrics snapshot per view. Each preflight reply can fail. Queueing the OpenRaft request and observing the next term are separate steps |
| Confirmation | `r3/handoff.rs`, `ready` and the tail of `transfer`. `r3/transport.rs`, `Request::Applied`. `r3/handoff/decision.rs`, `Plan::select`, `elected`, `survivors_ready`, `confirmed` and `resume_after` | `verification/r3-leader-transfer/probe.rs` compiles these decisions. The remote read barrier and other voter's application are inputs to one decision, followed by a separate recheck at the source |

## Run and read

Use Rust 1.88.0, Python 3.11+, Java 25 and TLA+ tools v1.7.4. Set `TLA2TOOLS` to the absolute JAR path with SHA-256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`. Set `JAVA` to the executable if needed.

```sh
lab=$(mktemp -d)
python3 -Bu verification/r3-leader-transfer/check.py --out "$lab/proof"
```

Use `--quick` for a clean model pass during edits. The full command compiles six isolated broken variants and then rebuilds the original bytes. Read **every** model result with pstack `/statechart`, including the control failures. Each case contains the populated model and labelled view. Compare the shortest path with `replay.json`. See `verification/r3-leader-transfer/README.md` for the Linux command, receipt audit and expected failures.

The clean and restored graphs each cover 211 states and 679 distinct labelled transitions. Check both success and refusal paths, the 13 action labels and the abort and clock edges from all 117 active states. A missing control, missing Rust decision, compiler error or changed graph needs investigation. A correct failure on the current code is a finding. Reproduce the observed inputs with the compiled probe and check the actual lock or timer tests for scheduling steps. If an observation cannot occur, inspect the abstraction and the code before classifying the failure. Keep the original evidence.

One fixed leader, two survivors, one possible concurrent call and three one-second ticks are modeled. The clock must advance for a timed exit. The model stops at the handoff decision. Timer scheduling, process teardown, the internal Raft algorithm, network delivery, storage correctness and client retries are outside the proof. The real SDK and process checks cover a bounded operating scenario. Use `r3-durable-resume` for cold ACK recovery.

After intended changes, inspect each boundary, update the mappings and control cases, check the Linux receipts, and rerun clean, broken and restored cases. Move the sync commit and checksums forward only after confirming the verification describes that commit. Use `/maintain-formal-verification-skill` for changes merged without a recheck.
