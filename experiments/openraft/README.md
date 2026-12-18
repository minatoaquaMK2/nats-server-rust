# Experimental OpenRaft application tests

From the repository root, using the experimental Rust toolchain (tested
with Rust 1.100.1; the standalone workspace does not need this dependency):

```sh
cargo test --locked --manifest-path experiments/openraft/Cargo.toml -- --nocapture
```

With the locked crates and Git revision cached, add `--offline`. To repeat
only the snapshot handoff with a fresh three-voter group on each run:

```sh
for i in 1 2 3; do
  cargo test --offline --locked --manifest-path experiments/openraft/Cargo.toml \
    --test three late_voter_installs_snapshot_then_applies_suffix_and_votes \
    -- --exact --nocapture || exit 1
done
```

The first test starts all three voters and checks a graceful leader change.
The second registers all three but initially starts only voters 1 and 2.
The majority commits a stream creation and the first binary message. The
test waits for both a snapshot and **confirmed prefix purge** on the leader,
then commits a second message before starting the empty third voter. A
matching last log ID alone does not count as a restore: the third voter
must expose exactly the original snapshot bytes and membership **before**
any test-side snapshot builder runs on that voter. All three state machines
must then produce the same updated image after applying the log suffix.

After the leader stops, the late voter is required for a quorum. Either
survivor may lead. Through committed commands the test reads the two
payloads, resubmits both message IDs to check the original sequences, and
confirms the next distinct publication gets sequence 3. It also checks
that an older, otherwise valid snapshot cannot rewind the restored state.

The fixture uses real OpenRaft instances and the JetStream replica adapter,
but an in-process bus and volatile test logs. The stream's file setting does
not make this a disk-recovery test. There is no broker listener, NATS client,
Go interoperability check, or standard-cluster guarantee here.

### Restored voter as successor

The third test, `restored_voter_leads_and_serves_committed_stream`, runs
the same purge, snapshot and suffix sequence but disables **campaigning
only** on the other surviving voter after catch-up. Its vote and replication
are still required: the configured voter set stays {1, 2, 3}. The test
requires node 3 to win and then serve the committed old reads, duplicate
checks and sequence-3 write above. It neither promotes a learner nor
installs a leader directly. The ordinary three-voter case preserves normal
compaction settings and autonomous elections. The existing late-voter
case also keeps autonomous elections. Only the snapshot cases set
immediate purge and zero retained prefix entries.

The election helper checks that the live peers agree, **then** waits for
a fresh quorum acknowledgement on that leader. Agreement on identity
alone need not imply a valid majority lease at client admission. This
wait is bounded and no failed application operation is retried. To run
the strict case separately, replace the filter in the loop above with
`restored_voter_leads_and_serves_committed_stream`; omit the filter and
`--exact` to run the three cases together.

### Three OS processes with signed loopback TCP

Run both process tests from the repository root, with the pinned toolchain
and dependencies cached (omit `--offline` for a normal Cargo setup):

```sh
cargo test --offline --locked --manifest-path experiments/openraft/Cargo.toml \
  --test process_tcp -- --nocapture
```

For one case, put its name after `--test process_tcp` and use
`-- --exact --nocapture`. The ignored `voter_process` is a subprocess
entry point, **not** a passing test case. The driver starts that same
test executable three times, checking the distinct PIDs at startup and
waiting for normal exit on shutdown.

- `signed_tcp_process_failover`: bootstrap three voters, create the R3
  stream and commit binary data. Check all three state-machine images
  before stopping the original leader. Require an autonomous election,
  a new majority acknowledgement, the old payload, duplicate detection,
  sequence 2 for a new publish, and matching images on both survivors.
- `signed_tcp_snapshot_recipient_leads`: start only voters 1 and 2 with
  voter 3's address reserved but no Raft instance accepting RPCs. The
  leader snapshots and purges the first committed message's prefix and
  commits the second message. Start voter 3; compare the received
  snapshot to the original bytes and metadata **before** building a
  local snapshot, then compare all images including the suffix. Suppress
  only the other survivor's campaign, not its vote. After the original
  leader exits, require restored voter 3 to win, read and deduplicate
  both messages, commit sequence 3, and match the other survivor.

The integration tests adapt the historical native experiment's signed
Raft transport (`0606eeb2`), not its broker or persistence code. Requests
and replies use test-specific framing and per-process ephemeral NKeys.
Members bind separate OS-assigned IPv4 loopback ports. Only public keys
and run-specific member addresses go to the controller. The leader
receives application commands over an inherited pipe, never over the peer
listener. The test has no NATS client endpoint or public control API and
does not start the ordinary NATS broker. Data and Raft logs are **volatile**.
This is not evidence for restart durability, standard cluster routes,
Go wire compatibility, broker client redelivery, or a production transport.

### Experimental embedded broker ingress

The opt-in `replica-ingress` feature exposes a loopback, token-authenticated
single-account `Server::start_replica_ingress` for a host-supplied committed
command callback. It is **not** a server CLI option. For the Linux CLI, see the
[ordinary and explicit deployments](../../distribution/clustered/README.md). The
listener has no local JetStream Engine: Create, Publish on `events.*`, Get
by sequence, and plain Stream Info all serialize through a bounded channel
to the same replicated state. Core dispatch never awaits consensus under
the broker lock. Replies use the original session/account, the ordinary
subscription lookup, and the connection-bound delivery path.

To exercise three independent processes with an installed, unmodified
nats-py 2.17.0, from the repository root (experimental Rust 1.100.1):

```sh
NATS_R3_PYTHON=/absolute/path/to/python cargo test --locked --offline \
  --manifest-path experiments/openraft/Cargo.toml --test process_tcp \
  official_client_ingress_failover -- --ignored --exact --nocapture
```

This starts three real Rust NATS client listeners plus the private signed
TCP Raft links. The driver only uses process pipes for bootstrap, leader
selection, readiness, lifecycle and observation. All application data,
including reads, uses the released JetStream client over NATS TCP.
After a confirmed publish the driver waits for three equal applied images,
shuts down the leader, and reopens an official client at the new leader.
It verifies the original payload and headers, duplicate suppression,
a second PubAck, readback, stream state, and two equal applied images.
The binary needs no Go service. Python is only the test client.

This is not follower forwarding, standard route discovery or general
JetStream support. No public replica/leader metadata is fabricated. The
driver chooses a fresh leader from real node observations, not a public
Stream Info cluster field. The profile uses R3 file-stream configuration
but storage and logs are **in memory**; there is no disk recovery claim.
No automatic client reconnection, multi-account operation, consumer, raw
store, or mixed-language compatibility is established.

### Offline application checkpoint

From the same directory and environment as the ingress test:

```sh
NATS_R3_PYTHON=/absolute/path/to/python cargo test --locked --offline \
  --manifest-path experiments/openraft/Cargo.toml --test process_tcp \
  official_client_offline_checkpoint_recovery -- --ignored --exact --nocapture
```

This repeats the official-client scenario above. After the ingress replies
and replica convergence, each voter explicitly exports one immutable image
into its own fresh private directory. Three exports contain sequence 1;
the two after election also contain sequence 2. **All** serving processes
exit before five fresh offline processes reopen their respective original
directories. No peer, Raft instance or listener starts in recovery mode.
Only identity and expected metadata come from the driver. Checks include
exact image equality, applied ID and membership, message bytes and duplicate
sequences at the saved logical clock, no overwrite, and refusal of a wrong
voter, applied ID or membership position.

`disk::save` and `disk::load` are opt-in maintenance operations with
synchronous local file I/O, not part of PubAck. The host must provision a
private directory per export and retain the trusted metadata separately.
The 16 MiB bound applies to the serialized snapshot body. Version and
node-bound checksum detect format mistakes and accidental damage; they
are not authentication. This does **not** persist votes, the remaining log
or member identity, put commits behind a disk barrier, rejoin a cluster or
prove crash durability. Never resume a voting node from this image alone.

### Same-client follower ingress across an abrupt leader exit

This opt-in **test host** profile uses the existing signed, pinned loopback
peer transport for at most one forwarding hop. The server issues a fresh
128-bit per-connection challenge that the signed frame must contain.
A follower checks the observed leader against the current voter set, and
the receiver only admits a pinned current voter while it observes itself
as leader. Raft still decides success. A stale target, unknown leader or
transport failure returns unavailable; no local application, transparent
retry, extra unauthenticated listener or reply inbox crosses the peer link.
A timeout is not proof that the operation did not commit.

With the same pinned nats-py and Rust versions:

```sh
NATS_R3_PYTHON=/absolute/path/to/python cargo test --locked --offline \
  --manifest-path experiments/openraft/Cargo.toml --test process_tcp \
  official_client_fixed_follower_failover -- --ignored --exact --nocapture
```

The driver keeps the authenticated follower's PID and NATS TCP endpoint
fixed. That follower can vote but cannot campaign for this fixture, so
both operations must traverse the same follower while a different
majority-acknowledged leader serves each phase. The pinned released client
connects once with automatic reconnection disabled; it reads bytes and
checks duplicate and new sequence acknowledgements before/after abrupt
leader process loss. It confirms stream reads return 503 on the same
connection when the other surviving voter is killed. The driver only
synchronizes at settled majorities; in-flight operations during elections
are not retried or claimed successful. This is not standard routes, disk
recovery, automatic endpoint reconnect or a production security profile.

### Pinned replication on actual Core routes (opt-in, Rust-only)

Build and run from the repository root, with the experimental Rust toolchain,
the locked dependency cache and nats-py 2.17.0:

```sh
cargo build --offline --locked --manifest-path experiments/openraft/Cargo.toml \
  --features r3-cli --bin nats-r3-local
python3 -B experiments/openraft/tests/launch_routed_cli.py \
  "$PWD/experiments/openraft/target/debug/nats-r3-local"
```

The launcher creates fresh private local state. It invokes the experimental
host with `--provision-r3` or `--resume-r3`, a config file, independent
server-key pins and `--routed`. Do not point it at a live store. This mode
uses the normal Rust broker's config parser, Core protocol-2 route listeners
and real subscription machinery, without a separate Raft TCP listener or
standalone JetStream engine. Its explicit three-voter manifest (not the seed
list) pins server NKeys, names and loopback listeners. Membership and the
storage identity are static. Both peers prove possession of their pinned
keys before routing. Signed, ordered control packets are server-only RMSGs
on the system account; they do not depend on or fan out to client interest.
Backend requests time out without retrying over a different transport.
Admission to a route queue is not a PubAck; an application timeout is not
proof that a request did not commit.

The two cold fixtures verify (1) one stream append and ordinary Core delivery
per publisher, without message ID deduplication, and (2) identical route and
client identities, Core binary traffic across all three links, public leader
loss, a fixed surviving client, pre-network disk replay and catch-up. The
profile is **not** the standard CLI. Ordinary configs still reject clustered
JetStream without a backend. No Go-peer Raft or raw disk interoperability,
encryption, pooled routes, implicit discovery, hot reload, general placement,
or arbitrary stream/consumer support is claimed. The profile uses a single
authenticated account and an R3 file limits stream on `events.*`; use a
trusted loopback network only. No compaction: both read and write commands
consume the bounded 4,096-entry, 16 MiB full-log budget. This is not an
unbounded or production-ready store.

For storage-boundary tests also build the ordinary Rust server and run:

```sh
python3 -B experiments/openraft/tests/competing_stores.py \
  "$PWD/target/debug/nats-server" "$PWD/experiments/openraft/target/debug/nats-r3-local"
```

On Unix the standalone server holds a shared root-directory lock in addition
to its existing per-account locks. The durable voter uses the exclusive lock
on the same directory. The test checks both sequential orders and competing
first launches using separate client ports. After the winner exits, foreign
storage markers must still prevent an empty second engine at that root.
These are advisory locks on a cooperating local filesystem, not a guarantee
against copied identities, directory replacement or noncooperating software.
