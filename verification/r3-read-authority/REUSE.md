# Which readers can share a majority confirmation?

**Share a later confirmation among already pending reads. Never lend a completed
read's authority to a subsequent invocation.** This is already possible inside
the pinned OpenRaft implementation. Keep the same default ReadIndex policy.
The ordinary Rust broker has limited opportunities to exploit it.

## Rule for one leadership

Fix a group, its voter set, leader, committed vote, leadership term and live
process. Let `S(v)` be the greatest **send** stamp acknowledged by voter `v` in
that leadership, or bottom. Stamps compare the leader's monotonic instant and
then the heartbeat round. There is no comparison between machines' clocks.
Write the majority watermark as

```text
W = max over quorums Q of min { S(v) | v in Q }
T(i) = (leader monotonic time at read registration, last heartbeat round)
F(i) = max(current-term no-op log ID, committed log ID captured for i)
```

A read needs `W > T(i)` and its **own** applied image at or beyond `F(i)`.
Retain the broker's term, voter, routing and applied-position checks as well.
OpenRaft counts the leader along with an answering voter in this R3 topology.
A minimum watermark can combine different RPCs. All contributing stamps must
cross the threshold. A non-heartbeat RPC uses round zero, so a later time can
qualify it and an equal time cannot. A heartbeat broadcast in a higher round
can qualify even at the same instant.

* [ReadIndex selects zero age](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/raft/linearizable_read/linearizer_option.rs#L165-L181).
  The [core path](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/core/raft_core.rs#L445-L518)
  checks leadership, captures an individual linearizer, records the threshold,
  requests a heartbeat if allowed, and queues the waiter. The strict fast
  comparison excludes a cached answer even when time stands still.
* [Leader progress](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/proposer/leader.rs#L288-L312)
  records send stamps by identity. Repeated responses from one peer do not
  supply extra voters. The [queue](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/core/linearizable_read/pending_read_queue.rs#L51-L100)
  releases the eligible prefix. Each waiter keeps its captured floor and gets
  the observed applied position. [Readiness](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/raft/linearizable_read/linearize_state.rs#L99-L155)
  compares log identities. Relaxed reads are off. The core checks satisfied
  requests before expiring unsatisfied ones on a delayed wake-up. The API's
  timeout or a dropped receiver can still discard a result. Do not infer a
  wall-time safety guarantee from this ordering.
* A [heartbeat reply](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/core/heartbeat/worker.rs#L153-L209)
  with a higher vote does not grant progress. A log conflict can still
  acknowledge leadership. It is not evidence that a follower has applied the
  desired image. Before updating the clock the
  [replication handler](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/engine/handler/replication_handler/mod.rs#L203-L223)
  checks the peer and replication stream ID. A new leadership inside the same
  process draws fresh IDs from a shared generator. IDs alone are not durable
  identities across restarts. Pending replies, waiters and streams must
  belong to the same active incarnation.
* One broadcast can be superseded before a
  [per-peer worker](https://github.com/databendlabs/openraft/blob/949610b8add14d9509fcdfa52089da21144272d4/openraft/src/core/heartbeat/worker.rs#L103-L148)
  takes the event. This is different from releasing several queue entries on
  one acknowledgement. Either effect may occur without the other.

## Why a pending read can use W

Assume non-Byzantine Raft, persistent term promises, a valid current-term
commit barrier, a single committed prefix, leader completeness and
monotone application. Assume send stamps preserve issue order in one live
epoch, including tie-breaking, and a response contributes only for its
authenticated voter, RPC and leadership. A pause need not have a known bound.

1. If a higher-term leader already existed before registration, its election
   quorum intersects every possible confirmation quorum. The intersecting
   voter cannot acknowledge the old leader as current for a new challenge
   after promising the higher term. It can deliver an earlier response late,
   but its original stamp cannot cross `T(i)`. A local leader flag can remain
   true during all of this. A fresh quorum rules out this history.
2. By leader completeness and the current-term barrier, the captured floor
   covers writes that completed before the invocation. Wait for it, check
   the actual locked, committed image and reject any known epoch change.
   An overlapping write may appear in that image. If the read returns a
   later image, use the actual through-position when reporting replica
   progress. A disconnected old leader cannot advance via uncommitted
   entries. A later election can overlap an already authorized call.
3. Apply the same argument independently to every waiter below `W`.
   They share the majority evidence. Their floors, timeouts, caller sessions,
   data, cancellation and replies remain separate. For example, if the
   floors are 9 and 10, an applied position of 9 unblocks just the first
   even when the queue has notified both.
4. A new call admitted in a stable minority has no qualifying peer response.
   Earlier acknowledgements and queued packets cannot satisfy it. After
   restart discard volatile proofs, channels and pending requests. Persisted
   membership and history are inputs to recovery only. A change of term or
   leadership invalidates the old waiters. Newly learned revocation is
   checked at both the leader and the forwarding voter.

[Raft's read-only argument](https://raft.github.io/raft.pdf#page=13)
and [the dissertation, §6.4](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf#page=91)
motivate these assumptions. The models check bounded consequences of them.
They do not prove that a full Raft implementation always supplies them.

## Why this bound matters

Consider two executions with the same local state and client messages. Both
have just obtained a successful confirmation. In one, the other two nodes
remain reachable. In the other, the network isolates the leader before the
next call starts. Until another exchange, the leader can see the same local
flags, elapsed times, old packets and log in both executions. A positive
answer based only on that history also succeeds in the isolated execution.
This violates the requested minority rule even if the other two have yet to
elect anyone. A post-admission exchange restores the distinction. Using
packet arrival time alone would let an old packet do the same harm.

For any finite set of pending readers in one epoch, sort thresholds in
nondecreasing order. The set satisfying `T(i) < W` is a prefix because any
earlier threshold is at most the last eligible one. Each contributing stamp
is later than each threshold in that prefix. Apply the per-reader argument
above to each remaining, uncancelled member. Removing or timing out a member
cannot make an ineligible stamp eligible. Each application floor can block
its own reader. A new epoch discards the whole prefix. The argument places
no numerical cap on the cohort. The executable checks use finite bounds.

One confirmation can therefore serve many calls pending at the relevant
send. An earlier, still-in-flight RPC might qualify for some of them. It
cannot qualify for an invocation admitted after its send. This limits which
coordination can be removed, even with perfect scheduling.

## What this means for the broker

For a concrete example, `queue.rs::prefix` registers sixteen readers on
one monotonic instant, with thresholds 0 through 15. A response from either
peer to round 16 drains all sixteen. An additional call admitted after
round 16 remains pending even when that response is still in flight.
An applied index of 16 makes only the readers with floors 9 through 16
ready. The test covers all cuts from no answer through round 16, then
forces role loss and checks a new term on the same node. These are real
OpenRaft data structures with a controlled schedule. The ordinary broker
need not create a burst of this size at the leader.

The path goes through `src/replica_ingress/activation.rs` and
`src/replica_ingress.rs::serve`. This worker awaits one handler at a time.
One ordinary ingress therefore cannot populate the leader's queue with many
simultaneous INFO requests, even with many clients. Requests from distinct
voters can overlap through `r3/route_rpc.rs` and `r3/metadata.rs::Query::here`.
The background enrollment monitor can be another user of ReadIndex.
The original serial StreamInfo, ConsumerInfo/WORK, ConsumerInfo/AUDIT calls
have no overlap. Neither coalescing nor a successful preceding write gives
the next call authority.

Keep `crates/nats-rust-routes/src/control.rs::Session::{seal,open}` for each
frame. Keep the expected peer, route generation and request-ID checks in
`route_rpc.rs`. Keep the committed vote and roster checks in `metadata.rs`.
A matching progress report only saves a replica-status lookup. It cannot
provide quorum. A timer, an old leader lease, a successful earlier SDK
operation, a match index or an in-flight request that began before a new
reader arrived cannot replace the checks. A positive lease with additional
timing and vote-inhibition assumptions would change the minority contract.

## Gate for a future single-ingress change

If concurrent demand at one ingress justifies a change, first evaluate a
bounded, contiguous prefix of already queued, pure INFO requests. Close the
prefix before starting the proof. Admit no later arrivals. Do not wait to
fill it. A write, pull, ACK, configuration change, pending pull wake-up,
handoff drain or different epoch cuts the prefix. Preserve per-caller
deadlines and session checks. Never hold a queue lock across a network wait.

Prefer the existing OpenRaft threshold per reader so that no transferable
application token needs to exist. A failure must preserve the current
`reject_batch` boundary, including prefetched items, without releasing a
positive result that still needs a final epoch check. Count capacity while
items are held. Explicitly test cancellation, dropped sessions, response
order, shutdown, parked pulls, mixed mutations, leadership changes and
minority-to-majority transitions before enabling any new scheduler.
These requirements concern a future scheduling change. This study changes
no handler, queue, transport, dependency version or public configuration.
