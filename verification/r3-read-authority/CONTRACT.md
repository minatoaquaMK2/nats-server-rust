# What a successful R3 INFO means

This contract covers StreamInfo and ConsumerInfo for an existing three-voter
file stream and an explicit-ACK durable. It excludes message GET, direct reads,
pulls, ACKs, publishes, configuration changes, R1, dynamic membership, elections
during initial placement, and any cross-API snapshot guarantee. Each INFO is a
separate invocation. A stream call followed by a consumer call can straddle a
commit or a leadership change.

## Go v2.15.4 at 0045630c9d65e23d6173642b071d4c5d78d0de87

[NATS describes separate groups](https://docs.nats.io/learn/topologies/jetstream-in-a-cluster)
for metadata, each stream and each consumer. Always observe the relevant group.
An active metadata leader, a connection to a particular server and an active
stream leader are three different facts.

1. [Entering leadership](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L6644-L6671)
   sets the internal role, sends initial peer state (like a no-op) and saves the
   index in `aflr`. [Processed](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L1626-L1664)
   rejects indices above commit and publishes `leaderState` only after
   `processed >= aflr` while still Leader. The separately reported applied
   index can lag. `Leader()` reads that flag. A group can also know of a leader
   without this node being leader.
2. The leader runs a [periodic check](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L3772-L3892).
   In the stock binary the [period and contact window](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L327-L350)
   are each 10 seconds. Count self in the peer set plus peers last heard
   from strictly less than 10 seconds ago. A fixed R3 needs two. Peer
   [contact](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L5504-L5527)
   is tracked before checking append success. This timestamp alone establishes
   neither replicated progress nor authorization for a particular request.
3. `lostQuorumLocked` defers when responses are queued or scale-up is younger
   than 10 seconds. With no further peer contacts, no deferral and a promptly
   scheduled ticker, the first eligible check is nominally 10 to under 20
   seconds after the last quorum-sustaining contact. The phase of the ticker
   matters. This estimate has no hard upper bound under pauses or repeated
   deferrals. A pause may delay the check even after a timer matures. A higher
   [vote request](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L6327-L6363)
   or [new leader append](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L4890-L4918)
   can cause earlier [demotion](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/raft.go#L6561-L6578).
   The 20-second candidate signal limiter at raft.go:6627 is a separate alert.
4. [StreamInfo](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_api.go#L2057-L2208)
   normally prefers the stream leader. The condition `!isStreamLeader &&
   !isLeaderless` can fall through on an established leaderless member.
   A successful local config and state projection with an empty leader can
   outlive demotion. There is no fixed cutoff for all successful stream INFOs.
5. [ConsumerInfo](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_api.go#L5643-L5788)
   normally selects the consumer leader. On a member with a recognized
   leaderless group it sends cluster unavailable. A non-leader may stay silent
   or report a delayed error. Both APIs include placement, offline and
   preferred-new-member branches. [Leaderlessness](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/jetstream_cluster.go#L1535-L1596)
   includes membership and startup-age conditions with strict `>` comparisons.
   Neither ordinary INFO handler runs a fresh per-request ReadIndex.

Do not infer a committed write from a local INFO. The observations describe
this pinned implementation and the measured profile. They give no universal
specification for all NATS APIs or other versions.

In the [isolated switch experiment](SWITCH.md), both of these client
histories occurred with the official Go release. The majority had confirmed
message 6 before the old stream leader was queried, yet it returned last
sequence 5 and its own leader name. In a separate cluster, the majority
had confirmed ACK 1 before the old consumer leader was queried, yet that
node returned ACK floor 0 and its own name. The old processes were running
and the client TCP and TLS connections had not changed. Neither the
success code nor a nonempty leader field is a per-read linearizability
certificate. The experiment also distinguishes a later empty leader label
from a negative API response.

## Rust acceptance boundary

Preserve the SDK shape, healthy state, stream and consumer identity, confirmed
delivery positions and ability to serve through a follower. The existing
enrolled Rust profile uses one fixed group. During loss of quorum the product
intentionally requires stronger evidence than Go's INFO fallback.

* For each successful operation there must be a committed catalog image that
  includes every write completed before its invocation. The image may include
  concurrent committed writes. Independently collected replica health, active
  times and leader labels are observations, not fields in a global atomic
  snapshot. No guarantee spans two invocations.
* Bind the leader, its committed vote and term, the fixed voter roster and
  current lifecycle. Start a quorum confirmation after the read was admitted.
  The old leader cannot use historical peer contacts, an old certificate, an
  election timer or knowledge of an earlier applied index. An isolated voter
  with no new majority exchange must reject a new invocation. Cancellation,
  transport errors and ambiguous outcomes do not authorize a reply.
* Require the current-term committed floor, wait for application and capture
  the state and its applied position together. Check the actual image against
  that floor and roster. Recheck the expected term and leader before returning
  on the leader and at a forwarding voter. Keep every frame authenticated and
  correlate it with the live request and route. A peer's optional applied
  report is only evidence for that peer's `current` field. Insufficient
  evidence needs the existing explicit Applied check.
* A successful read can overlap a later election or partition. A quorum that
  answered a new challenge during this operation can establish a point inside
  its interval even if a reply is delayed. No asynchronous protocol can infer
  live connectivity at the instant the client receives the result from an
  earlier exchange. Locally known revocation must stop the operation. A
  subsequent invocation needs fresh evidence of its own.

The reasoning follows [Raft §6.4](https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf#page=91).
The boundary assumes ordinary crash faults, persistent vote and log safety,
a single committed prefix and leader completeness. It is a read rule layered
over Raft. The bounded models do not prove the underlying consensus protocol,
filesystem, cryptography, executor scheduling or bounded wall-clock liveness.
