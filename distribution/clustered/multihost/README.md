# Fixed private-network JetStream on Linux

This experimental mode runs three **Rust** brokers with independent local
disks. It uses the ordinary root binary and a deliberately narrow configuration.
Each voter gets its own TLS identity and signing key. A trusted operator pins
all three identities in advance. A route URL only supplies an address.
There is no network enrollment or common directory. UIDs may differ.

The default [loopback deployment](../README.md#ordinary-configuration) and the
[version 2 fixed loopback deployment](../README.md#fixed-credentials-in-a-disposable-working-directory)
keep their own admission, credential and storage rules. Select this profile
only in a new isolated lab. Leave `NATS_R3_LOCAL_OWNER` unset.

## Prepare the three voters

Use one dedicated service user and a durable local filesystem per voter.
Restrict the route port to the two named peers and client access to trusted
clients. Use three different static RFC 1918 IPv4 addresses, directly
reachable without NAT. Use ext4 with `O_TMPFILE` and mount `/proc/self/fd`
for [interrupted image updates](../README.md#log-compaction-and-recovery).
Both listeners on each voter use its own address and
distinct ports from 1024 through 65535. Keep clocks synchronized.

Build from the repository root with Rust 1.88.0 and the locked dependencies.
The second binary only generates a key offline.

```sh
export CARGO_TARGET_DIR="$PWD/target"
cargo build --release --locked --bin nats-server
cargo build --locked --manifest-path experiments/openraft/Cargo.toml \
    --features r3-cli --bin nats-r3-local
```

1. Choose an unused absolute directory `D` on each host under the local
   service user's home. Make `D` and the empty `D/store` mode 0700. Use
   canonical paths through trusted parents, without symlinks. The config
   directory and store are locked exclusively while the member runs. Use
   single-link, owner-owned mode 0600 regular files for all inputs.

   ```sh
   set -eu
   umask 077
   D="$HOME/private"
   mkdir -m 700 "$D" "$D/store"
   X="$D/server.conf"
   ```

2. Issue a distinct PEM certificate and key per member from the private lab
   CA. Each leaf needs its own IP SAN and must be valid for client and
   server authentication. Put the leaf followed by any intermediates in
   `cert.pem`, its private key in `key.pem` and the trusted CA certificates
   in `ca.pem`. Keep all three under `D`. Do not distribute the CA signing key.
3. Run the next commands **once** for each never-used voter. Use a fresh
   signing key even if an earlier deployment had the same name or IP. Exchange
   only the public server key and the lowercase leaf digest over a trusted
   channel. Never copy another voter's seed or TLS key.

```sh
public=$("$CARGO_TARGET_DIR/debug/nats-r3-local" --new-local-key "$X.r3.seed")
printf '%s\n' "$public"
openssl x509 -in "$D/cert.pem" -outform DER | sha256sum
```

4. Put the same JSON roster in `X.r3.json` on all three hosts. Substitute
   real server public keys and 64-character leaf digests for every placeholder.
   Use distinct server names and unique keys and digests. Names and cluster
   are 1–64 ASCII letters, digits, underscores or hyphens. The broker sorts by
   name, assigns IDs 1, 2 and 3 and hashes the canonical roster. The digest
   binds even the other peer's client port into the route handshake and disk.

```json
{
  "version": 3,
  "cluster": "triple",
  "members": [
    {"name":"A","listen":"10.77.0.11:6222","client":"10.77.0.11:4222","key":"<A public>","cert_sha256":"<A digest>"},
    {"name":"B","listen":"10.77.0.22:6222","client":"10.77.0.22:4222","key":"<B public>","cert_sha256":"<B digest>"},
    {"name":"C","listen":"10.77.0.33:6222","client":"10.77.0.33:4222","key":"<C public>","cert_sha256":"<C digest>"}
  ]
}
```

5. Create `X`. Here is voter A's configuration with `D=/home/node-1/private`.
   Use the correct per-host paths, name and addresses, and exactly the two
   other routes. Replace the token placeholder with an independent random
   client secret of at least 32 printable non-space ASCII characters, for
   example 32 random bytes encoded as hex. The test uses a common token on
   all three client listeners. Keep the token out of command lines and logs.

```text
server_name: A
listen: "10.77.0.11:4222"
authorization { token: "<replace>" }
jetstream { store_dir: "/home/node-1/private/store" }
tls {
    cert_file: "/home/node-1/private/cert.pem"
    key_file: "/home/node-1/private/key.pem"
    ca_file: "/home/node-1/private/ca.pem"
    min_version: "1.3"
}
cluster {
    name: triple
    listen: "10.77.0.11:6222"
    routes: ["nats-route://10.77.0.22:6222", "nats-route://10.77.0.33:6222"]
    pool_size: -1
    compression: off
    no_advertise: true
    tls {
        cert_file: "/home/node-1/private/cert.pem"
        key_file: "/home/node-1/private/key.pem"
        ca_file: "/home/node-1/private/ca.pem"
        min_version: "1.3"
        verify: true
    }
}
```

6. Authorize first use **only once**, after checking the roster. For each
   new seed write its own public key plus exactly one LF. Keep the permit
   private. This is a local operator authorization. Knowledge of a public
   key does not authenticate a voter. Possession of the corresponding signing
   key and TLS identity is required.

```sh
( set -C; printf '%s\n' "$public" > "$X.r3.seed.init" )
```

## Validate, start and restart

```sh
"$CARGO_TARGET_DIR/release/nats-server" -c "$X" -t
"$CARGO_TARGET_DIR/release/nats-server" -c "$X"
```

Use only these options. Validation reads local credentials and any existing
image, without creating files, consuming the permit, binding or contacting
peers. A port conflict on first start leaves the permit untouched. After
reserving the listeners the broker locks both directories, rechecks inputs,
writes and syncs `X.r3.seed.used`, retires `X.r3.seed.init` and seals
`store/.nats-r3`. The checksummed records bind the voter, roster, owner,
directory identities and a fresh nonce. Keep both records and `store/raft.full`
on their original filesystems with the original keys.

* The first sorted voter (A here) proposes the initial membership once.
  Start all three before shutting any down. B and C alone can route Core
  without initializing a new group. After the group commits, any two current
  voters may elect a leader. Every successful JetStream operation requires a
  live quorum. Requests without a quorum receive an unavailable response or
  can time out during a transition. A lost confirmation is ambiguous.
* Clients use NATS INFO followed by TLS 1.3, CA and IP verification and
  token authentication. The example suppresses client URL advertisements.
  Routes perform mutual
  TLS 1.3 with the expected peer IP and exact leaf digest before any NATS
  greeting. A separate signed challenge binds the server key and group.
  Raft and snapshots travel on these unpooled routes. There is no extra
  consensus port, route discovery or plaintext fallback.
* Restart using the same `-c` command without recreating anything. Missing,
  inconsistent or corrupted ownership records, a changed roster, or a disk
  without a valid vote and committed image prevent startup. If startup was
  interrupted before a committed image exists, stop and preserve the group.
  There is no automatic repair. For a disposable fixture use an entirely
  new deployment with new keys and empty disks. Never reissue a permit.
* Protect the operator, local accounts and storage. Local locks and identity
  records cannot prevent a copied VM, simultaneous use of cloned credentials
  or rollback of all original state. Key rotation, live roster changes, disk
  moves, mixed versions and rolling upgrades are outside this profile.
* The same [consumer limits](../README.md#replicated-pull-durable) and
  [snapshot limits](../README.md#log-compaction-and-recovery) apply. Use up to two
  explicit-ACK pull durables per stream with batch one. All streams and
  consumers share one three-voter group and leader. Keep the checksummed image within 16 MiB including
  the snapshot and remaining log, with at most 4096 trailing entries.
  This profile does not implement Go Raft, mixed clusters or Go store handoff.

## Single-seed client discovery

By default keep `no_advertise: true` and supply all intended seeds to
clients. To publish an endpoint, set both of the following on that voter.
For voter A, add this **top-level** setting.

```conf
client_advertise: "10.77.0.11:4222"
```

Change `no_advertise` to `false` **inside the existing cluster block**.
Use the respective client address on each participating voter. It must
exactly match both the local client listener and the operator's `client`
entry in the version 3 roster. A missing switch, implicit advertisement,
aliases, route advertisement and CLI overrides are rejected. The fixed
profile supports only literal private IPv4 endpoints, with ports of at
least 1024. Each node can use a different client port. No changes to
listener addresses or the Raft deployment are required.

**Visibility.** Like the [pinned Go server](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/route.go),
an enabled server can include those addresses in its **plaintext initial
INFO, before client TLS and token authentication**. Enable this only
where every host that can reach the port may learn these client endpoints.
Until the first eligible peer joins, the list is absent. The server
publishes its own endpoint first, then the endpoints of direct peers
that have opted in and completed mutual TLS and the roster-bound signed
challenge. Removing a peer updates the list, leaving just the local
address after the last one leaves. Protocol 1 gets the current list
after the first PONG and receives further changes over TLS. A listed
endpoint indicates a route, without promising a JetStream quorum.

**Turning it off.** Set `cluster.no_advertise` back to `true` and restart
with the original credentials and disk. This suppresses local listings
and offers to peers. It cannot erase URLs already cached by a client.
Recreate the client from trusted seeds to discard an old pool. Changing
the roster or rotating credentials is outside this procedure.

The [official-client test](single_seed.py) uses nats-py 2.17.0. It
discards URLs from the plaintext greeting and normally reuses the seed
name when checking discovered IPs. Each test leaf has its own IP SAN
and a common service DNS SAN. The service name below is used for
certificate verification only. Dialing uses numeric IPs, with no DNS,
proxy or second seed. Keep the same authorized client token and
trusted service identity on all intended targets.

```python
import ssl
import nats

context = ssl.create_default_context(cafile=ca_file)
context.minimum_version = ssl.TLSVersion.TLSv1_3
nc = await nats.connect(servers=["tls://10.77.0.11:4222"], token=token,
                        tls=context, tls_hostname="r3.test")
```

The example assumes this service name is covered by the trusted
certificates. With only separate per-IP certificates, the tested
client rejects a new IP under the original seed name. Keep certificate
and hostname checks enabled.

## Reproduce

Run `./distribution/clustered/test_logic.sh` on Linux to check admission,
credential binding, claim races, snapshot validation, ingress and quorum
logic directly. With Python 3.13 and nats-py 2.17.0, run
`python3 -B distribution/clustered/multihost/test_lab.py` for deterministic
socket evidence checks.

The process gate uses a fourth Linux VM as controller. It requires the
isolated lab described in `NATS-R3-MULTIHOST-RESULT.md` and its replay
recipe. The controller has only the route to `10.77.0.0/24` and three
private console channels. Each broker VM runs [worker.py](worker.py) on
its own disk as a different UID. Each read-only input directory contains
only the guest tools, worker and the same three server binaries under
`candidate`, `go` and `previous`. The driver validates their hashes, creates
fresh per-run fixtures and records the real sockets, process exits, wire
events, validation traces and compressed disk images.

```sh
./distribution/clustered/multihost/test_lab.sh \
    "$CANDIDATE" "$PINNED_GO_ARM64" "$PREVIOUS" "$KEYGEN" "$NEW_RESULTS"
```

The existing gate checks the pinned Go configuration first, then the original Rust
boundary, mismatched deployments, and three repetitions each of leader
loss with snapshot recovery and a live partition with healing. Only the
test switch drops traffic between brokers. All application interactions
use official client connections. The server takes only `-c`. Missing VMs
are blocked (exit 77). These tests cover separate Linux kernels on one
physical host. They cannot establish physical fault isolation, WAN
behavior or production suitability.
Run the discovery gate separately on a fresh output directory in the
same isolated controller. The replay recipe accompanies
`NATS-R3-CLIENT-DISCOVERY-RESULT.md`.

```sh
./distribution/clustered/multihost/test_discovery.sh \
    "$CANDIDATE" "$PINNED_GO_ARM64" "$KEYGEN" "$NEW_DISCOVERY_RESULTS"
```

This gate checks raw INFO and PONG order, hidden and mixed peers,
and advertised names. Go alone also covers plaintext, implicit
advertisement and port aliases. Rust also checks divergent rosters
and read-only preflight. Each broker runs three repetitions of each
positive scenario with an official client seeded only at A. The tests
cover delayed membership, an existing mesh with different ports, and
a peer restarting with discovery first disabled and then enabled.
The seed is killed after encrypted discovery. The same client must
open a fresh verified TLS connection, receive a Core message on the
original subscription and advance the existing durable past a pending
hole. The older follower test requires zero reconnects and is scored
separately. Negative cases check suppression, isolation and mismatched
certificate names. Broker logic and configuration assertions also
run directly under `./distribution/clustered/test_logic.sh`.

## Multiple streams

Run the following gate in the same lab. The recipe in
`NATS-R3-MULTI-STREAM-RESULT.md` also builds the prior release for
the [cold upgrade test](../README.md#replicated-pull-durable).

```sh
./distribution/clustered/multihost/test_multi_stream.sh \
    "$CANDIDATE" "$PINNED_GO_ARM64" "$KEYGEN" "$NEW_MULTI_RESULTS"
```

The driver runs three fresh clusters of each implementation. It creates
`ORDERS` and `RETURNS` with disjoint wildcard subjects, a durable named
`WORK` on each and overlapping message IDs. It leaves a different ACK
hole in each stream. One voter falls behind, rejoins and catches up.
For Rust the driver also verifies the installed snapshot and all three
local histories, including every retained message and pending delivery.

After killing the ORDERS leader, the driver uses a surviving follower's
original TLS session for both streams. It stops a second broker and tests
ACKs, publishing and stream deletion in the isolated minority. A timeout
is recorded separately from an explicit error. Neither proves the final
disposition of an in-flight operation. After cold restart on the original
disks the test checks the exact counts and ACK holes, resolves one hole,
deletes that stream with a pull pending, then writes the survivor and
restarts again before resolving its original hole.

The Go comparison uses ordinary client operations. The Rust-specific
on-disk checks use the private profile and a shared Raft group throughout.
The test does not require the Go streams or consumers to have the same leader.

## Two durables on one stream

Run in the disposable four-guest lab with a new output directory.

```sh
./distribution/clustered/multihost/test_dual_consumer.sh \
    "$CANDIDATE" "$PINNED_GO_ARM64" "$KEYGEN" "$NEW_DUAL_RESULTS"
```

For each implementation the first cluster tests deletion and same-name
recreation on the same record, then parks a pull on each consumer. Only the
deleted consumer should get a 409. The survivor should receive the next
publication. Three further fresh clusters leave gaps at sequences 2 and 4
on `WORK` and `AUDIT`. They stop and rejoin a voter, terminate the current
`WORK` leader and continue both subscriptions on one surviving follower's
original TLS connection. They then check minority publish, ACK and delete
requests, cold recovery, deletion, recreation and settlement of the
surviving consumer's original ACK. A lost confirmation remains ambiguous.
The test also checks the resulting state on the original disks.

For Rust, the driver decodes the actual compacted images and compares
every message, receipt and pending position across the three voters. It
checks the lagging node's snapshot installation and replays each disk with
both peers offline. Go exposes three distinct Raft group IDs. The Rust
profile uses a single shared group, leader and log throughout.
