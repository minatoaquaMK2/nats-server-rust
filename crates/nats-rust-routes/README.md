# Native NATS server links

Reference: [nats-io/nats-server v2.15.4](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87/server).
No external server, FFI or child process is used by the Rust runtime. The upstream Go server is a **test oracle** only.

## Scope

These are three independent, mutually exclusive link types. They are **not** production cluster implementations.
Use a trusted, isolated host for the ordinary Core, leaf and gateway examples below. Their listeners have no link credentials or encryption. Keep untrusted workloads away from them.

The [private R3 profile](../../distribution/clustered/multihost/README.md) uses a separate constructor with prebound listeners. It requires three pinned private IPv4 endpoints, mutual TLS 1.3 before the greeting, an exact leaf certificate per peer and the signed control handshake. It does not enable discovery, mixed Go/Rust Raft, leaf or gateway links across hosts.

| Link | Implemented | Important limits |
| --- | --- | --- |
| Route | CONNECT/INFO, RS+/RS-, account-aware RMSG/HMSG, wildcard/queue interests, per-member queue weights including local eligibility, client URL changes, reconnect snapshots, single-seed route discovery | Named or automatically named, one-hop peers on an isolated host. No arbitrary gossip chains, route permissions, S2 or clustered JetStream. |
| Route pool | Default, equal- and unequal-width pools, legacy peer negotiation, single-seed discovery, FNV-1a placement, dedicated account lanes and subscription replay | One seed per dialer, 1–32 shared sockets and up to 32 dedicated sockets per remote. No live resizing or migrating account pins. |
| Leaf | Spoke or hub, CONNECT / account acknowledgement, LS+/LS-, LMSG/HMSG, loop marker, local queue priority, reconnect | One link, global account only. No chained leaves, account remapping, URL discovery, proxy, TLS, leaf authentication or WebSocket leaf links. |
| Gateway | One reciprocal pair of TCP connections, interest-only snapshots, RS+/RS-, RMSG/HMSG, mapped request/reply, local queue priority | One global-account pair. No third-party gossip, federation, old optimistic interest mode, per-client distributed mappings, gateway credentials or TLS. |

The server CLI and config use three shared sockets when `cluster.pool_size` is omitted or zero. Explicit `pool_size: -1` requests the legacy, single account-qualified connection, including when the other peer is pooled. The embeddable `Routes::start()` retains its single-link default: use `Routes::start_with_options()` with a positive `pool_size` and any required account pins for pools. Use matching pinned-account and system-account settings on pooled peers. Only uncompressed routes are supported.

On a pooled pair, the larger configured size sets the number of shared sockets, but routing is directional. Each subscriber advertises interest on the lane selected by 32-bit FNV-1a(account) modulo **its own** configured width. Publishers therefore send on the lane selected by the receiver. A 2-to-4 pair opens four shared sockets; the two directions need not carry a given account on the same socket. A pinned account gets a separate socket, whose RS+/RS-/RMSG/HMSG frames omit the account token after negotiation. By default the server adds a dedicated `$SYS` socket. This is a transport property, not full system-service parity.

The primary connection learns the peer ID and width before starting secondary connections. Losing it tears down that group; a fresh primary negotiates again on reconnect. Traffic across already-discovered, unrelated direct pairs does not depend on that primary.

A listener without a cluster name generates a 22-character alphanumeric name. A configured name prevails over a generated name; two generated names converge on the lexicographically larger one. `--cluster` and `--cluster_listen` accept loopback listeners. `--client_advertise` and `--cluster_advertise` are restricted to numeric loopback or `localhost`; `--no_advertise` suppresses client discovery URLs but does not turn off the server-to-server link.

For route discovery, spokes can both dial the same explicitly configured seed. The seed forwards the new spoke's sanitized route INFO to previously connected spokes. A Rust spoke follows hints **only from a configured seed**, on the same numeric loopback IP and an unprivileged port. Before sending its CONNECT it checks the target route's INFO for matching server ID, name, cluster, IP and port. These cross-checks are not cryptographic authentication. Implicit dials are bounded to 32 pending remote endpoints, 32 simultaneously connecting sockets and one initial attempt plus any configured positive `connect_retries`. Explicit seeds reconnect independently. There is no indefinite retry of a failed implicit connection without another announcement. Established spoke-to-spoke connections survive stopping the seed; this is not durable message replay or Raft failover.

For gateways, the acceptor returns a single TCP connection to the peer's advertised unprivileged port on the same loopback IP. The peer must identify itself with the same server ID and gateway name before the reverse CONNECT is sent. The two directions have independent connection counters. One direction carries a server's publications, the other carries its subscriptions. Third-party gateway addresses are never followed.

Forwarding is best effort, not durable: a full outbound link buffer closes the connection to avoid permanently inconsistent interest. Reconnection replays subscriptions, not publications. The broker inbound channel is not a persistent queue. A client-origin publication may be sent to remote peers. A received publication is dispatched only to local recipients, with the selected queue names.

## Example configurations

Run separate server processes with distinct client ports and names. These snippets are alternatives, not blocks to combine. Bind client and monitoring listeners to loopback as well.

**Routes**, left and right respectively:

```text
cluster {name: LOCAL, listen: "127.0.0.1:6222", pool_size: -1, compression: off}
```

```text
cluster {
  name: LOCAL
  listen: "127.0.0.1:6223"
  pool_size: -1
  compression: off
  routes: ["nats-route://127.0.0.1:6222"]
}
```

A third server copying the second configuration, changing its server name and client port, and listening on route port 6224 instead of 6223, can discover a direct route to the second server via the seed at 6222.

**Route pool** example for two matching peers. The second peer also sets `routes: ["nats-route://127.0.0.1:6222"]` and listens on port 6223. This example creates five physical links: three shared, one for P, and one for the default system account.

```text
accounts { P { users: [{user: p, password: fixture}] } }
cluster {
  name: LOCAL
  listen: "127.0.0.1:6222"
  pool_size: 3
  accounts: ["P"]
  compression: off
}
```

To add a third spoke to the pooled test, configure the same account list and pool size with a different server name and listen ports, and point only at the seed on 6222. The seed announces each new peer once on the ordinary pool control route and separately announces any dedicated accounts. A validated hint creates one physical socket per shared lane or one for the named dedicated account. As with legacy links, no publication is relayed through the seed.

**Leaf**, hub and spoke respectively:

```text
leafnodes {listen: "127.0.0.1:7422"}
```

```text
leafnodes {remotes: [{url: "nats://127.0.0.1:7422"}]}
```

**Gateway**, left and right respectively:

```text
gateway {name: A, listen: "127.0.0.1:7222"}
```

```text
gateway {
  name: B
  listen: "127.0.0.1:7223"
  gateways: [{name: A, urls: ["nats://127.0.0.1:7222"]}]
}
```

## Reproduce

From the server project root, set `NATS_GO_ORACLE` to the absolute path of the verified upstream binary described in `parity/README.md`.

```sh
cargo build --locked
cargo test --manifest-path crates/nats-rust-routes/Cargo.toml
NATS_GO_ORACLE="$NATS_GO_ORACLE" cargo test \
  --manifest-path crates/nats-rust-routes/Cargo.toml \
  --test mixed -- --ignored --test-threads=1
python3 -B crates/nats-rust-routes/tests/live_servers.py \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE" --topology all
python3 -B crates/nats-rust-routes/tests/route_cli.py \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE"
python3 -B crates/nats-rust-routes/tests/route_pool.py \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE" \
  --sizes 1 2 3 4 --report verification/route-pool.json
python3 -B crates/nats-rust-routes/tests/route_pool.py --widths \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE" \
  --report verification/route-pool-widths.json
python3 -B crates/nats-rust-routes/tests/pool_mesh.py \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE"
python3 -B crates/nats-rust-routes/tests/pool_mesh.py --four \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE"
python3 -B crates/nats-rust-routes/tests/mesh.py \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE"
```

The first test command checks native behavior; Go-backed cases are marked ignored unless explicitly selected. The second tests the Rust protocol layer against a stock Go process in each connection direction. The first Python check launches **two full server executables** per case, not an in-process mock: Go/Go control, Go accepting Rust, Rust accepting Go, and Rust/Rust. It verifies ordinary and queue delivery in both directions, binary headers, request/reply, auto-unsubscribe, no-responders, link monitoring and restart with surviving subscriptions. The route cases additionally test same-subject isolation between two named accounts. A passing matrix establishes these scenarios only, not 1:1 feature parity.

The mesh check runs all eight Go/Rust combinations for seed, first spoke, second spoke. It compares live client URL sets and actual peer IDs before and after stopping the seed and reintroducing it with a new ID and a different client port, without reconnecting the spoke clients. Each order includes 64 ordered binary publications. Use `--pairings GGG,RRR` for the Go-only and Rust-only controls.

Use `--all-four` on the same command for the four-process spoke-replacement matrix. In each of the 16 assignments, A is the only seed and B/C/D know only A at startup. The suite exchanges eight ordered binary messages per directed pair among four nodes, stops B and exchanges traffic among the three survivors, then restarts B with a fresh identity and client port and verifies all pairs again. This is 240 payloads per assignment. The three-server case instead stops A to demonstrate survival of the discovered direct connection.

The pool test runs Go/Go, Rust/Rust and both mixed assignments per size, with and without a dedicated P account. It checks physical connection counts and account names in `/routez`, every account's outgoing and incoming per-socket message deltas, and 96 ordered publications per assignment across six accounts sharing one subject. Half are HPUBs. The monitor exposes route IDs rather than pool indices; the test therefore checks equivalence classes against Go's FNV-1a mapping, not fabricated numeric per-route indices. Use `--without-system` to test with the system account disabled on both servers.

The pooled mesh test uses three ordinary sockets plus separate P and $SYS sockets between each pair. It checks physical route identities, client discovery, and eight ordered HPUB messages per directed pair on each of four accounts (one per shared lane and P). It exchanges messages before, during and after stopping the seed (three nodes) or first spoke (four nodes) and replacing it on the same route port with a new identity and client port. The ordinary account connections stay open throughout. This proves Core NATS traffic after convergence, not durability during reconnect or clustered JetStream.


The `--widths` pair matrix additionally compares both directions for 2/3, 2/4, 1/3 and explicit legacy/3 pairs, plus two default-configured peers. For these fixtures only, the report labels an **omitted** pool size as 0. Add `--without-system` to repeat without the system route. Add `--mixed-widths` to either pooled mesh command to configure A/B/C/D as 3/2/4/1. Each pair must converge independently on its expected physical count and account set before and after node replacement. These are startup and reconnection tests, not hot reconfiguration tests.
