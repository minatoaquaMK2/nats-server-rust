# Owner-local node identity catalog (Linux only)

This crate implements owner, member and disk continuity for the
[Linux broker](../clustered/README.md). The broker retains the listeners.
The backend owns the Raft state and verifies a live majority separately.

## Managed installation

The ordinary CLI passes the existing home directory to `Plan::inspect_default`.
Inspection locks the directory without creating files. A serving invocation
reserves both sockets and checks the home and store again before its claim.
Under a short exclusive home lock, it prepares `.nats-r3.pending`, syncs
a private installation receipt to `.nats-r3.install`, then publishes the
complete `.nats-r3` directory with `RENAME_NOREPLACE` and syncs the home.
The receipt binds the UID, home, catalog directory and random namespace.
A pending directory, a lone receipt or a lone catalog stops startup.

The managed catalog records a one-to-one mapping between hashed absolute
store paths and private store IDs in the same durable write as the fence.
This prevents assigning a missing store to a different route set. Each
managed store contains a private `.nats-r3` identity directory and, after
activation, `raft.full`. The server checks the name, scope, original
directories, key, installation history and image. A new claim cannot
adopt even an empty existing directory. Managed and explicit catalogs
cannot substitute for one another.

The home and managed store parent must be owned by the current UID and
deny group and other writes. Private directories still require mode 0700.
The trust boundary assumes a stable home and durable original filesystem.
Complete erasure of all evidence or coordinated rollback of matching
records by the trusted operator cannot be distinguished from an earlier
state. This profile has no automatic retirement or disaster recovery.

## Explicit installation and common constraints

The caller already controls an explicit private owner state root on a
supported **durable local** filesystem, plus a separate, dedicated private
directory for each node identity. The low-level claim API takes existing
directories. The broker adapter creates only the configured data directory
and its dedicated sibling identity directory for a new node. The explicit profile
requires separate owner provisioning. No global state or automatic
cleanup is used.

Same-UID processes, root, and the filesystem are trusted. This provides
neither multi-host identity nor confidentiality or protection from an
arbitrary cooperating-UID process modifying its own files. On Linux it uses
flock, directory fsync and atomic renameat2 NOREPLACE for first installs.
Filesystems that implement those operations incorrectly are out of scope;
this prototype is not a power-loss, filesystem or remote-mount certification.

* Explicit provision requires a genuinely empty directory. Every later
  open validates the same persisted owner namespace (random 256-bit value),
  effective/real owner and installation device/inode. Unknown, lost,
  truncated, noncanonical or copied state does not silently provision.
* A Scope describes exactly three distinct fixed **numeric IPv4
  loopback** high port locators, sorted and labelled. They are constraints
  on local enrollment, not identity proof, membership, or quorum. This
  module cannot see route INFO or parse seed URLs. In one catalog, scopes
  with disjoint locator hulls may share the same human cluster and node
  names; overlapping scopes cannot silently merge, and an already-fenced
  endpoint can only be resumed by its original matching private directory.
* A successful claim returns a fresh or original persistent server NKey's
  public ID and private store ID. A held IdentityLease locks this exact
  identity directory even after the short catalog lock is released.
  Separate calls open separate directory descriptors. Ordered guard drop
  explicitly releases only its own flock, even if a fork-before-exec
  momentarily retains a CLOEXEC alias. A killed process cannot run this
  destructor; a pre-exec inherited descriptor may keep the lease busy
  until it closes. That is temporary exclusion, never another acceptance.
  The persistent
  fence remains after graceful shutdown, SIGKILL and process restart.
  No operation retires or reassigns a fence. A lease does not verify
  that this port is bound, authorized on a direct link, able to vote, or
  serving any data.
* Directory walk uses openat with NOFOLLOW and validates owner/permissions
  at every level. Final directories must be mode 0700. Allow an ancestor
  owned by the current UID or root; group/other write is allowed only on
  a trusted-owner sticky ancestor (e.g. the test system's /tmp). Child
  paths are opened relative to the verified directory descriptors.
  Stable anchors use device/inode and reopen the requested path to reject
  replacement. A moved but intact member directory with the original
  device/inode is its original identity; a copied/deleted/recreated
  directory is not. Record files are bounded, versioned, canonical,
  checksummed, owner-only regular files with one hardlink and mode 0600;
  checksums detect damage, not tampering by the trusted owner. One catalog
  currently permits at most 256 fences.
* On first claim: lock catalog then identity directory, validate
  both, generate in-process server key/store ID, atomically persist and
  fsync the catalog fence, **then** atomically persist and fsync the
  private identity file. Enforce no-overwrite on each file's first create
  and fsync the parent directory after publication. If the process exits
  between these transitions, the fence survives with no identity
  authority and requires explicit repair. A scratch file left after
  abrupt exit, wrong seed, unknown file, or missing record fails closed.
  An unsupported on-disk Go, standalone, old experimental or raw Raft
  directory cannot be enrolled automatically.

## Integration constraints

The explicit broker adapter validates the owner and the private parent of
the configured store. For a store named `store`, the adapter holds distinct
locks on `store.r3.identity` and `store`. The signed fence includes both
directory identities. The data lock remains held across Core startup,
enrollment, replay and Raft writes. Ordinary non-broker identity records
retain their original serialization.

The catalog records each member's verified installation and consumes the
first-start permission before creating `raft.full`. A crash in that window
can require manual recovery. Missing or uninitialized images are never
replaced with a new group. Until every installation is durable, certified
members continue answering original signers. When everyone has only a
promise, the original enrollment can retry for the same roster.
`Lease::await_activation` consumes the lease and yields a single opaque
activation with a signer and locked disk. Only the backend can establish
a live majority and commit a command.

The caller supplies a bound listener and a directly connected socket.
Each side signs the same fenced identity and socket transcript, with fresh
challenges and role separation. Only a live outbound link proves the peer's
listener and can be used to promise. The key remains inside the crate.
Enrollment requires separate outbound dials before route duplicate suppression.
The control transport accepts a signing capability without exposing the seed.

Two distinct outbound witnesses plus the original local lease allow exactly
one immutable founding roster per identity. The private record promotes from
v1 to v2 before the first signature; v2 without its journal will not open.
The witnesses are checked on both sides of the disk sync. A failed attempt
may leave an unsigned promise and can retry only for the same roster. Three
verified distinct statements establish a historical certificate, not a live
quorum or authorization to open a new Raft store. Restoring an older, intact
record by the trusted owner is not detected. The adapter rechecks the live
catalog and original disk before handing off to the backend.

The crate must not relax existing profile pins or client/route permission
checks. Membership must not be synthesized from seed order, active
connections, reachable node count, deleted disks, or a switch to
this profile. A rebuilt or fully wiped installation needs operator
recovery/retirement; no automatic disaster recovery or raw data migration
is provided.

## Tests

From the repository root with Rust 1.85.1 or compatible Linux toolchain
and the locked dependency cache:

    cargo fmt --manifest-path distribution/local-owner-catalog/Cargo.toml --all -- --check
    cargo test --offline --locked --manifest-path distribution/local-owner-catalog/Cargo.toml

Real integration subprocesses use only temporary private paths and
synthetic data. Direct witness and founding tests use real loopback TCP
sockets; these are not production route sessions. A separate process holds the owner
directory lock; two runnable processes compete over a fresh endpoint;
a held original lease rejects a concurrent process, and after SIGKILL
a newly launched process resumes the exact same key/namespace/store ID.
Another real test abruptly exits between the two durable writes, showing
a cold restart refuses to recreate the missing identity. The tests also
cover same-name disjoint scopes, scope overlap, changed/blank/copied
stores and catalogs, invalid link/mode, nonlocal locators, corrupted
catalog, and unavailable private state. Process helper is ignored by the
top-level test harness but explicitly spawned by the real tests. Do not
interpret test results as a successful centralized/dynamic Rust NATS
cluster, disk power-loss validation, or the standard replicas.failover gate.

## Initial enrollment driver

`enrollment::enroll` is a one-attempt, blocking helper for first enrollment
only. The caller supplies the already bound exclusive listener and its
original lease; the same listener remains owned by the caller on return.
The helper runs accepts alongside outbound handshakes. A requested peer's
port is only a hint until authenticated against the private owner catalog.
The network uses one overall deadline and bounded frames; cancellation
stops network waits, not an in-progress filesystem sync.

The process test starts three children at different times with fixed
endpoints and dedicated local state, with no readiness or port files.
It also checks an absent third member and cancellation.

## Interrupted founding

Call `enrollment::serve_recovery` on a certified original and
`enrollment::recover` on a member with a durable promise. Each call handles
one bounded attempt on the original listener. The recovery handshake binds
both challenges to the locally verified roster. The responder sends the
three stored signatures. The recipient verifies them against its existing
promise and current owner catalog before saving the certificate. The third
signer can be offline. Neither helper provisions state, starts a broker,
or establishes a live Raft quorum.
