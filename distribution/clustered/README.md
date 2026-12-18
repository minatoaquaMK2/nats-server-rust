# Local three-voter JetStream on Linux

The ordinary Linux `nats-server` built from the repository root links the
three-voter backend. Use the same CLI for standalone servers, existing
[fixed credentials](#fixed-credentials-in-a-disposable-working-directory)
and the closed same-host deployment below. The separate Cargo package in
this directory retains its explicit deployment policy.

Use a trusted, single-user Linux host with a durable local filesystem.
All local clients can reach the unauthenticated Core listener. The profile
supports a single group of three fixed voters, a single account and a
subset of file-backed R3 streams. Dynamic membership, per-stream placement,
replicated consumers and Go Raft or FileStore interoperability are outside
this profile. The log is limited to 4096 entries or 16 MiB, with no compaction.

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
  same full three-member Raft group; this is not general placement. No update,
  delete, consumer, reserved protocol/reply subject or wildcard first token.
  A follower's local catalog miss asks the current leader under a quorum
  read barrier before deciding whether to submit a publish. Unrelated Core
  payloads are not logged. With unavailable catalog/quorum, a known stream
  reports unavailability; a lookup that cannot establish either match or
  absence emits no JS ACK. Saturation is likewise ambiguous, not evidence
  of a missing stream. Unsupported catalog subject patterns return 400
  (10052) in this profile. These are bounded workloads, not a throughput test.
  The full-image log is bounded to 4096 entries and 16 MiB, with no
  compaction. Stream INFO and GET are ordered commands and consume log space;
  the catalog-only lookup uses ReadIndex without appending a payload. Core readiness is not peer quorum;
  lack of quorum rejects operations, whereas a stopped router or Raft core
  terminates the process. No local JetStream fallback. The replay receipt
  includes message/dedup hashes and should be kept private.

## Staged Core on Linux

The ordinary Linux binary selects the managed path above when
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
