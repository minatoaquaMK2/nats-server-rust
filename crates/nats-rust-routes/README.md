# Native NATS server links

Reference: [nats-io/nats-server v2.15.4](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87/server).
No external server, FFI or child process is used by the Rust runtime. The upstream Go server is a **test oracle** only.

## Scope

These are three independent, mutually exclusive link types. They are **not** production cluster implementations.
Use a trusted, isolated host: the listeners intentionally have no link credentials or encryption, and loopback alone is not authentication. Do not run untrusted local workloads alongside them.

| Link | Implemented | Important limits |
| --- | --- | --- |
| Route | CONNECT/INFO, RS+/RS-, account-aware RMSG/HMSG, wildcard/queue interests, per-member queue weights including local eligibility, client URL changes, reconnect snapshots, single-seed route discovery | Named, one-hop peers on an isolated host. No arbitrary gossip chains, route permissions, dedicated account sockets, native route pools, S2 or clustered JetStream. |
| Leaf | Spoke or hub, CONNECT / account acknowledgement, LS+/LS-, LMSG/HMSG, loop marker, local queue priority, reconnect | One link, global account only. No chained leaves, account remapping, URL discovery, proxy, TLS, leaf authentication or WebSocket leaf links. |
| Gateway | One reciprocal pair of TCP connections, interest-only snapshots, RS+/RS-, RMSG/HMSG, mapped request/reply, local queue priority | One global-account pair. No third-party gossip, federation, old optimistic interest mode, per-client distributed mappings, gateway credentials or TLS. |

The default Go route pool/compression **offer** can negotiate a legacy single link. This is not a Rust implementation of pooling or compression. A default Go dialer may also attempt and reject a separate dedicated system-account link. Use the explicit settings below for clean tests.

For route discovery, spokes can both dial the same explicitly configured seed. The seed forwards the new spoke's sanitized route INFO to previously connected spokes. A Rust spoke follows hints **only from a configured seed**, on the same numeric loopback IP and an unprivileged port. Before sending its CONNECT it checks the target route's INFO for matching server ID, name, cluster, IP and port. These cross-checks are not cryptographic authentication. Implicit dials are bounded (32 outstanding, three attempts per announcement). There is no indefinite retry of a failed implicit connection without another announcement. Established spoke-to-spoke connections survive stopping the seed; this is not durable message replay or Raft failover.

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
python3 -B crates/nats-rust-routes/tests/mesh.py \
  --parity parity --rust target/debug/nats-server --go "$NATS_GO_ORACLE"
```

The first test command checks native behavior; Go-backed cases are marked ignored unless explicitly selected. The second tests the Rust protocol layer against a stock Go process in each connection direction. The first Python check launches **two full server executables** per case, not an in-process mock: Go/Go control, Go accepting Rust, Rust accepting Go, and Rust/Rust. It verifies ordinary and queue delivery in both directions, binary headers, request/reply, auto-unsubscribe, no-responders, link monitoring and restart with surviving subscriptions. The route cases additionally test same-subject isolation between two named accounts. A passing matrix establishes these scenarios only, not 1:1 feature parity.

The mesh check runs all eight Go/Rust combinations for seed, first spoke, second spoke. It compares live client URL sets and actual peer IDs before and after stopping the seed and reintroducing it with a new ID and a different client port, without reconnecting the spoke clients. Each order includes 64 ordered binary publications. Use `--pairings GGG,RRR` for the Go-only and Rust-only controls.

Use `--all-four` on the same command for the four-process spoke-replacement matrix. In each of the 16 assignments, A is the only seed and B/C/D know only A at startup. The suite exchanges eight ordered binary messages per directed pair among four nodes, stops B and exchanges traffic among the three survivors, then restarts B with a fresh identity and client port and verifies all pairs again. This is 240 payloads per assignment. The three-server case instead stops A to demonstrate survival of the discovered direct connection.
