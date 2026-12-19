# Three-voter JetStream on Linux

The ordinary Linux `nats-server` built from the repository root links the
three-voter backend. Use the same CLI for standalone servers, existing
[version 2 fixed credentials](#fixed-credentials-in-a-disposable-working-directory),
the closed same-host deployment below and the
[version 3 private network profile](multihost/README.md). The last option
requires explicit provisioning on three Linux hosts with distinct addresses.
It uses local disks and pinned TLS identities without a shared owner catalog.
The separate Cargo package in this directory retains its explicit deployment policy.

## Same-host scope

Use a trusted, single-user Linux host with a durable local filesystem.
All local clients can reach the unauthenticated Core listener. The profile
supports a single group of three fixed voters, a single account and a
subset of file-backed R3 streams. The ordinary local deployment supports
[up to two replicated pull durables per stream](#replicated-pull-durable). Dynamic membership,
per-stream placement and Go Raft or FileStore interoperability are outside
this profile. The enrolled group [checkpoints its committed log](#log-compaction-and-recovery).
The complete disk image must fit in 16 MiB, with at most 4096 retained log entries.

## Ordinary configuration

Use the same Unix user and home directory for all three servers. Give each
server a distinct working directory and an unused store path. For example,
put this in `A/server.conf` and run `nats-server -c server.conf` from `A`.

```text
server_name: A
host: "127.0.0.1"
port: 4222
jetstream { store_dir: "store" }
cluster {
  name: triple
  listen: "127.0.0.1:6222"
  routes: ["nats-route://127.0.0.1:6223", "nats-route://127.0.0.1:6224"]
  pool_size: -1
  compression: off
}
```

| Directory and server name | Client port | Route port | Both peer ports |
| --- | ---: | ---: | --- |
| A | 4222 | 6222 | 6223, 6224 |
| B | 4223 | 6223 | 6222, 6224 |
| C | 4224 | 6224 | 6222, 6223 |

Use the same template for B and C with the values from the table. Keep
all addresses numeric IPv4 loopback. The first process serves Core while
the others start. Every member needs two authenticated direct witnesses.
Only a current Raft majority can authorize JetStream operations. The
[staged startup](#staged-core-on-linux) section describes error replies.

The default path needs no enrollment flag, external key file or provisioning
tool. The home and store parent must already exist, belong to the process
owner, have user read/write/search permission and deny group and other
writes. Use absolute, normalized paths without symlinks for the home and
any absolute store path. The server creates the private store itself.
A pre-existing unregistered directory, even empty, is ambiguous.

Keep `$HOME/.nats-r3`, its installation receipt `$HOME/.nats-r3.install`
and each original store together. Keys live inside `store/.nats-r3`.
The owner catalog reserves the path and directory identities even before
the first Raft image. Missing, partial or conflicting records require
operator recovery. Never treat a new home or a wiped store as a recovery
method. `nats-server -c server.conf -t` validates configuration, existing
installation records and initialized image bytes without claiming an
identity, binding sockets or opening a Raft service.

### Reproduce the ordinary tests

Use a recent Rust compiler (the pinned OpenRaft revision requires at least
1.88), cached dependencies and an isolated target directory. The direct
[Rust logic tests](#rust-logic-tests) run on Linux without any external
server. The process tests also need Python 3.11+, nats-py 2.17.0 and
`strace` for syscall assertions. Choose fresh output directories.

```sh
export CARGO_TARGET_DIR="$PWD/target/ordinary"
./distribution/clustered/test_logic.sh
cargo build --locked --offline --release --bin nats-server
server="$CARGO_TARGET_DIR/release/nats-server"
python3 -B distribution/clustered/verify_default.py "$server" --trace-dir "$CARGO_TARGET_DIR/trace"
```

On Linux x86-64 with the [pinned Go v2.15.4 binary](../../parity/README.md),
the following runs both the unchanged `replicas.failover` case and the
config-only process suite three times on the same Rust executable.

```sh
./distribution/clustered/test_default.sh "$server" "$GO_NATS" "$CARGO_TARGET_DIR/three-rounds"
```

The process suite kills the observed leader with both followers connected,
then reads and writes through the client that stayed on a follower.
It restarts the original leader alone and verifies its pre-network replay,
isolated rejections, catch-up and another committed write.

## Replicated pull durable

Use the ordinary closed three-node configuration above. Create R3 file
limits streams with disjoint application subjects. Each can have up to
two named explicit-ACK pull durables. A stream configured with
`max_consumers: 1` allows only one. Stream sequence numbers and message
deduplication belong to the stream. Each durable has its own delivery
number, pending set, redelivery deadlines and ACK floor. Durable names
and message IDs can be reused across streams.

All streams and consumers share one Raft group, leader, log and disk
budget. A stalled group affects all of them. Go's separate groups,
independent elections and dynamic placement are outside this profile.
For enrolled local and private clusters, each Stream INFO and Consumer
INFO uses a fresh ReadIndex on the leader. The leader reads the result
and its applied log position together. A follower is current only if
it confirms application through that position on the authenticated
route. A heartbeat can carry this evidence if it was sent after the
read began. Otherwise the leader asks separately. Neither path substitutes
for the majority check. The version 2 loopback path stays stream-only.

With an existing nats-py 2.17.0 connection `nc` to any voter, a fresh
catalog and a live majority, the following publishes and confirms one item.

```python
from nats.js.api import AckPolicy, ConsumerConfig, StorageType

js = nc.jetstream(timeout=5)
await js.add_stream(name="CASE", subjects=["events.>"], storage=StorageType.FILE,
                    num_replicas=3)
await js.add_consumer("CASE", config=ConsumerConfig(
    name="WORK", durable_name="WORK", num_replicas=3, ack_policy=AckPolicy.EXPLICIT))
sub = await js.pull_subscribe("events.>", durable="WORK", stream="CASE")
await js.publish("events.a", b"hello")
msg, = await sub.fetch(1, timeout=5)
await msg.ack_sync(timeout=5)
info = await js.consumer_info("CASE", "WORK")
assert info.ack_floor.stream_seq == 1
```

* Request `num_replicas=3` on both objects. Use a contiguous stream
  starting at 1 with no eviction or rollups. The supported durable has
  explicit ACKs, deliver-all, instant replay and default limits. It accepts
  a positive `ack_wait` (default 30 seconds) and an optional filter equal to
  the only stream subject. Recreating the same configuration keeps its
  cursor. A conflicting configuration is rejected. A third durable on
  that stream receives error 10026.
* Use a batch of one. An empty no-wait pull receives 404. An expiring
  pull waits up to its requested deadline and receives 408 if still empty.
  Requests over 30 seconds are outside the supported profile. Omitted
  expiry defaults to 30 seconds for a waiting request. Unsupported options
  include larger batches, heartbeats, push, NAK, progress ACKs and updates.
  Up to 512 waits per front end are ephemeral. `num_waiting` counts that
  server's waits for the requested stream and durable only. Reissue
  outstanding pulls after disconnection.
* A successful `ack_sync` confirms a committed ACK. Missing confirmation is
  ambiguous. Inspect consumer INFO once a majority is available, or retry
  the same issued ACK subject. A duplicate needs a new quorum operation
  and cannot advance the position twice. A delivery that committed before
  its reply was lost can be redelivered after AckWait. The stream position
  stays fixed on retry and the consumer sequence advances. Handle messages
  idempotently.
* Without a majority, JSON APIs return 503 (10008). Pull and ACK requests
  receive a 503 status header. A client without header support cannot get
  an empty success in place of a negative status. Use a header-capable
  client. Message GET, delivery attempts and ACKs, including duplicates,
  are ordered commands in the shared log. Compaction preserves their effects.
  New metadata reads leave the replicated clock unchanged. A fast reader's
  clock cannot expire a message ID seen by a subsequent leader with a
  slower clock. Deduplication cleanup runs on the next logged command.
  Historical INFO entries still advance the clock during replay.
  The durable keeps one first-attempt record per delivered stream sequence
  and up to 4096 outstanding history slots for retries and recent deliveries.
  It folds first attempts into the retained history when the window fills.
  A full window of retries rejects further deliveries on that durable with 503.
* `await js.delete_consumer("CASE", "WORK")` removes only that durable.
  Its parked pulls receive 409 when they observe the deletion. Other
  consumers keep their history, pending ACKs and waits. Creating the name
  again starts at the first retained message. A new consumer created on
  this stream after its first consumer deletion uses an extended v2 ACK
  subject with the creation time as the final token. Clients must return
  the complete reply subject unchanged. This Rust extension keeps old ACKs
  from settling new deliveries of the same message. Default Go v2.15.4
  can issue the same ACK subject again. Existing consumers keep their
  original subjects. The official nats-py 2.17.0 client reads both forms.
* `await js.delete_stream("CASE")` removes the stream and all its durables
  in one commit. A recreated stream starts fresh. Per-message deletion and
  purge remain outside this profile. An absent response to a write or
  deletion is ambiguous. Inspect state once a majority is available.

Stop all three brokers before upgrading and retain the original
directories and identities. A sole durable still uses application image
version 3 or 4. Several streams with one each use version 5. Version 6
stores ordered histories by stream and durable when a stream has two
consumers or has had a consumer deleted. One retirement boundary per such
stream survives even when no consumers remain. Stream deletion removes
that boundary. The outer checksummed disk format is unchanged.

The leader marks new consumer creates with scope `durable`. Logs without
a scope retain the original catalog-wide limit on replay. Scope `stream`
retains the previous limit of one per stream. This preserves a previously
rejected create through a cold upgrade. Keep all voters on the same
revision. Older readers do not support the new log operations or version
6 images. Rolling upgrades and downgrade are unsupported.

To verify a cold upgrade, build the previous `eda571400a0a89cfcf97c66d49975c04e3ccb573`
tree as `PREVIOUS` and the current tree as `server`, then run the following
on Linux with nats-py 2.17.0 and strace.

```sh
python3 -B distribution/clustered/verify_stream_upgrade.py "$server" \
    "$CARGO_TARGET_DIR/stream-upgrade" "$PREVIOUS" --trace
```

For the next upgrade boundary, build tree
`462b2f4dd6a76f3adc9efe31fb1c3151e97fd890` as `TWO_STREAMS`. This test
creates a real version 5 snapshot, preserves a rejected create in its
committed suffix and checks all three original disks in isolation before
joining. It then uses two durables on each of two streams and reopens the
version 6 images.

```sh
python3 -B distribution/clustered/verify_dual_upgrade.py "$server" \
    "$CARGO_TARGET_DIR/dual-upgrade" "$TWO_STREAMS" --trace
```

The cross-VM tests check [two streams](multihost/README.md#multiple-streams)
and [two durables](multihost/README.md#two-durables-on-one-stream) against
pinned Go. Run the ordinary single-stream client tests
with the same paths as above. The script
runs the fixed Go oracle before Rust on separate synthetic disks and kills
the actual consumer leader in each of three rounds. Both binaries receive
only `-c FILE`. Go is a test dependency.

```sh
./distribution/clustered/test_consumer.sh "$server" "$GO_NATS" "$CARGO_TARGET_DIR/durable"
```

The [Rust logic tests](#rust-logic-tests) also cover replay at different
commit watermarks, all 120 ACK orders for five deliveries, validation of
stored positions, response framing, cancellation and bounded pull waits.

## Log compaction and recovery

Enrolled local voters and version 3 private voters use OpenRaft snapshots of the
catalog. No extra broker option is needed. The version 2 fixed-credential
deployment below retains its original full-log policy.

* The regular policy requests a snapshot every 128 entries. A voter also
  requests one after a commit if the serialized log and descriptor reach
  2 MiB. Both paths use the applied state, including all retained messages,
  message IDs, consumer progress, pending deadlines and issued ACKs.
* A voter syncs the checksummed snapshot, vote, exact committed log ID and
  remaining entries as a single `raft.full` generation. Each replacement
  uses a temporary file, file sync, atomic rename and directory sync.
  OpenRaft can then reclaim the covered prefix. If the process stops in
  between, the next start applies only entries after the snapshot through
  the exact commit. An uncommitted suffix remains uncommitted.
* For an initialized Linux catalog or private voter, use a filesystem with
  `O_TMPFILE` and a mounted `/proc/self/fd`. Writes stay anonymous through
  file sync. In the interval between link and rename, a single pending
  name carries the voter's signature over the directory, both file
  identities, lengths and checksummed headers. A restart verifies that
  receipt and both checksums. Only `raft.full` supplies state. The next
  locked update discards the verified pending file. Validation never
  consumes it. Extra files, a missing primary, a replacement inode or
  invalid contents prevent recovery. Without anonymous file support the
  original named temporary file policy remains in effect. A kill during
  such a write can leave an unrecognized file and prevent restart. Do
  not rename or delete unrecognized files to force startup.
* A returning voter keeps its identity. If the leader has purged the logs
  it needs, the voter receives a snapshot in 256 KiB pieces over the same
  authenticated broker route. A partial transfer cannot confirm installation.
  The voter verifies the group, membership, log ID and checksums. It replays
  any committed tail before serving the resulting state. Client requests still
  require a live majority.
* For the same-host owner catalog, stop all three processes before upgrading. Keep all three original stores,
  their private owner catalog and installation receipt together. A valid
  `NR3FULL1` log can be read directly. Before the election a large or full
  log can be repacked at its exact committed prefix while the voter holds its
  disk lease. Configuration validation with `-t` never performs this step.
  The first checkpoint writes `NR3SNAP2`. Old servers cannot reopen it.
  Mixed revisions, rollback on those disks and reconstruction from a lone
  snapshot are unsupported.
* This is a bounded local store. Leave room in the 16 MiB image for both the
  snapshot and unpurged log during replacement. Large retained data, too
  many redeliveries or persistently blocked compaction can exhaust capacity.
  Stop and inspect a storage failure. Keep all original files. Never delete
  an image to restart a voter. Atomic replacement rewrites the entire image,
  so throughput falls as the retained state grows.

For repeatable tests use a fresh output directory and the ordinary release
server built above. These scripts start only synthetic instances with
`nats-server -c FILE` and an isolated home. The first workload uses duplicate
ACKs. The second crosses 16 MiB of cumulative log payload. The third publishes
and pulls 4105 messages while one original voter is offline, leaving sequence
2 unconfirmed. Both recovery tests check the real route installation, loss
of the leader, a stable minority and cold replay of all three disks.
Add `--trace` to the Python recovery and upgrade drivers to save `strace`
evidence for `-t` on each original disk. The checks require read-only opens
of the original roster, voter identity and image. They reject any bind,
connect, listen or file mutation.

```sh
out=$(mktemp -d)
python3 -B distribution/clustered/verify_log_limit.py "$server" "$out/limit"
python3 -B distribution/clustered/verify_snapshot_bytes.py "$server" "$out/bytes" --trace
python3 -B distribution/clustered/verify_compaction.py "$server" "$out/compact" --trace
```

To reproduce the old stop and then upgrade the same synthetic disks, set
`previous` to an ordinary Rust release built from source tree
`861f2431efdd1b33866bab42b0996ba59e043ace`. Keep both binaries in separate
target directories.

```sh
python3 -B distribution/clustered/verify_legacy_log.py "$server" "$out/upgrade" "$previous" --trace
```

## Fixed credentials in a disposable working directory

Commands from the checkout root. The example assumes an available
modern Rust toolchain (tested on 1.100.1), the pinned Git and registry
sources already in Cargo's cache and Python with `nats-py==2.17.0`.
Use separate target directories so a clustered binary never overwrites
the default target with the same filename.

```sh
export CARGO_TARGET_DIR="$PWD/target/clustered"
cargo build --locked --offline --manifest-path distribution/clustered/Cargo.toml --bin nats-server
cargo build --locked --offline --manifest-path experiments/openraft/Cargo.toml --features r3-cli --bin nats-r3-local
python3 -B distribution/clustered/verify.py "$CARGO_TARGET_DIR/debug/nats-server" "$CARGO_TARGET_DIR/debug/nats-r3-local"
cargo test --locked --offline --manifest-path experiments/openraft/Cargo.toml -p nats-openraft-apply --features native --lib
cargo test --locked --offline --features replica-ingress --lib stopped_backend_terminates_cli_and_releases_listener
python3 -B verification/check.py --offline --rust "$CARGO_TARGET_DIR/debug/nats-server" --out "$CARGO_TARGET_DIR/quick" --only wire-core --only wire-cli --only wire-jetstream
```

The harness generates fresh test keys **offline only**. Every serving
process uses `nats-server -c <file>`, including restart, without a separate
RPC listener or a child server. One fresh group checks six cross-broker
Core deliveries and exactly two appends without dedup headers. Two more
groups exercise SIGKILL and SIGTERM leader replacement, deduplication,
same-argv replay from the former leader's disk before opening listeners,
catch-up, subsequent writes and minority read/write 503 responses. These
last two minority checks isolate a follower; they are not an incumbent
partition test. Preflight also checks that `-t` and a competing lock holder
cannot change the store or consume the new key.

## Boundaries of this profile

* Three explicitly provisioned, mutually pinned server keys and names, one
  token-authenticated client account, default system account, absolute
  store directory, loopback listeners, two unpooled routes per member,
  `pool_size: -1`, `no_advertise: true`, `compression: off`. No TLS, dynamic
  membership, cluster reload or public deployments. The fixture generates
  exact example configurations and validates CLI overrides.
* For each private configuration file `X`, provide its own private server
  seed in `X.r3.seed` and a private JSON manifest in `X.r3.json` with
  `version: 2`, `cluster` and exactly three `members` (each `name`, route
  `listen` address and public server `key`). Names sort into stable voter
  IDs, and only the first initializes a fresh group. The manifest binds
  the voter group. Route seeds must match. Once both locators are verified,
  the smaller public server key dials each pair. This prevents a reciprocal
  connection from replacing a route during an RPC. A pinned follower may
  wait up to 650 ms for its first committed membership before resolving a
  metadata read. No submitted operation is retried.
  Version 1 manifests and stores are intentionally not upgraded automatically.
  Provision a fresh disposable group with new keys for this trial.
* Use a trusted, private local directory. On initial startup the store
  must exist and be empty. After locking it, the process exclusively
  creates and syncs `X.r3.seed.used` before persisting the initial image.
  A partial bootstrap may consume the identity. Missing or uninitialized
  state is rejected, not automatically reprovisioned. Never remove the
  marker, copy keys, or restart with an empty replacement store. If a
  new test deployment failed partway, discard that disposable deployment
  and provision an entirely new group with new keys. There is no automated
  recovery of lost voters. Configuration checks are not a disk-replay or
  peer-health test.
* Normal create/info/get and publish for multiple file-backed R3 limits
  streams on disjoint application subject patterns. Every stream uses the
  same full three-member Raft group. The fixed-credential profile excludes
  consumers, updates, deletes, reserved protocol/reply subjects and
  wildcard first tokens.
  A follower's local catalog miss asks the current leader under a quorum
  read barrier before deciding whether to submit a publish. Unrelated Core
  payloads are not logged. With unavailable catalog/quorum, a known stream
  reports unavailability; a lookup that cannot establish either match or
  absence emits no JS ACK. Saturation is likewise ambiguous, not evidence
  of a missing stream. Unsupported catalog subject patterns return 400
  (10052) in this profile. These are bounded workloads, not a throughput test.
  The fixed-credential deployment retains a full log limited to 4096
  entries and 16 MiB. Stream INFO and GET are ordered commands and consume
  log space. The catalog-only lookup uses ReadIndex without appending a
  payload. Lack of quorum rejects operations. A stopped router or Raft core
  terminates the process. No local JetStream fallback. The replay receipt
  includes message/dedup hashes and should be kept private.

## Staged Core on Linux

For the local loopback profile the Linux binary selects the managed path when
`NATS_R3_LOCAL_OWNER` is absent. Setting this variable selects an existing
explicit catalog and requires a pre-provisioned absolute directory. The
separate build from this directory requires **both** the `local-enrollment`
feature and the variable to activate the explicit profile.
Use one trusted owner and a private local filesystem. All clients on the
loopback interface can use Core without a token. Do not use this on a
shared or public host. Existing authenticated configurations take the
pinned path. Partial pins, mixed profiles and missing owner state fail
validation. Standalone configurations keep their ordinary behavior.

### Rust logic tests

Run `./distribution/clustered/test_logic.sh` on Linux from the checkout root
with the locked dependencies cached. The script runs the Rust unit tests
directly. It needs neither a separate server process nor Python or Go.
It returns 77 on non-Linux hosts. Some fixtures use ephemeral loopback sockets
for real listener ownership and authenticated witnesses.

* The broker tests inspect the waiting and attached states, the local engine,
  descriptor and identity checks, CLI preflight, notification loss, current
  session routing and failure of a queued batch. A one-slot queue forces
  saturation deterministically even with a Core subscriber.
* The owner tests exercise concurrent installation, lock contention, stale
  plans, directory replacement, damaged history and path reservations.
  They step through the durable promise, recovered certificate and
  installed roster, then check both directory locks and first-start consumption.
  Cancellation tests cover the retry budget and drop of the async startup task.
* The OpenRaft tests exercise voter sets, roles, changing terms and failures
  during a read barrier. They reopen a real log with an uncommitted tail, check
  the applied subject patterns and attempt isolated reads and writes.
  They also exercise snapshot creation, install and purge, interruption
  before and after rename, interrupted transfers, conflicting state,
  saturated legacy recovery and replay with pending ACKs.

### Explicit deployment with real broker processes

Run from the checkout root in Linux with the locked sources cached.
The process suite uses Python's standard library and private temporary
directories. It provisions its own test owner and runs the same
`nats-server -a 127.0.0.1 -p PORT -c FILE` through every restart.

```sh
export CARGO_TARGET_DIR="$PWD/target/staged"
cargo build --locked --offline --manifest-path distribution/local-owner-catalog/Cargo.toml --example provision
cargo build --locked --offline --manifest-path distribution/clustered/Cargo.toml --features local-enrollment --bin nats-server
server="$CARGO_TARGET_DIR/debug/nats-server"
provision="$CARGO_TARGET_DIR/debug/examples/provision"
python3 -B distribution/clustered/verify_staged.py "$server" "$provision" Waiting
python3 -B distribution/clustered/verify_staged.py "$server" "$provision" Cluster
cargo test --locked --offline --manifest-path distribution/clustered/Cargo.toml --features local-enrollment --test interrupted
```

For a manual deployment, create an empty mode 0700 owner directory and
run `"$provision" /absolute/path/to/owner` **once**, offline. Each node
runs in its own mode 0700 working directory. Use the three configurations
in `verify_staged.py` with unique names and six distinct high numbered
IPv4 loopback ports. Each configuration lists both peer routes, disables
pooling and compression and specifies a private `store_dir`. Set the same
`NATS_R3_LOCAL_OWNER` for all three processes. Add `-t` for a read-only
check without binding either listener. Validation cannot establish peer
health or prove that a Raft image will replay.

* After local validation, reservation of both sockets and the store claim,
  Core starts immediately. Client sockets and subscriptions survive the
  route handoff. Enrollment borrows the existing route listener for bounded
  attempts. SIGTERM cancels network waits. The broker and backend share an
  eight-second shutdown deadline. Filesystem calls already in progress
  depend on the local filesystem returning.
* Until all three durable certificates agree, a certified member can help
  an original peer recover. The [owner catalog](../local-owner-catalog/README.md)
  fences the data and identity directories separately. In explicit mode,
  keep the owner state, `store` and `store.r3.identity` together across restarts.
  A missing, copied or partially initialized disk requires operator action.
* A signed roster authorizes route identity and disk opening. Existing
  images must replay the exact committed prefix before any Raft traffic.
  The INFO JetStream flag follows live checks. Each operation also needs
  a fresh majority read barrier in the same term and a successful commit
  to produce a successful JetStream response. There is no standalone engine.
* Before quorum, API requests and identifiable publish requests receive
  error 503 (10008). A publish without a reply can still reach Core.
  A bare request with a Core responder can be an ordinary RPC. Explicit
  publish headers or a locally applied stream disambiguate it. A snapshot of
  applied subject patterns lets a full ingress queue reject a known publish
  without blocking the broker or granting access to the data. No request
  is replayed from the enrollment phase when the group becomes ready.
  The supported stream subset and full-image limits above still apply.
