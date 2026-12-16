# Native NATS server links

Reference: [nats-io/nats-server v2.15.4](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87/server).
No external server, FFI or child process is used by the Rust runtime. The upstream Go server is a **test oracle** only.

## Scope

These are three independent, mutually exclusive link types. They are **not** production cluster implementations.
Use a trusted, isolated host: the listeners intentionally have no link credentials or encryption, and loopback alone is not authentication. Do not run untrusted local workloads alongside them.

| Link | Implemented | Important limits |
| --- | --- | --- |
| Route | CONNECT/INFO, RS+/RS-, account-aware RMSG/HMSG, wildcard/queue interests, per-member queue weights including local eligibility, client URL changes, reconnect snapshots | Explicit, named, one-hop peers only. No implicit route mesh, route permissions, dedicated account sockets, native route pools, S2 or clustered JetStream. |
| Leaf | Spoke or hub, CONNECT / account acknowledgement, LS+/LS-, LMSG/HMSG, loop marker, local queue priority, reconnect | One link, global account only. No chained leaves, account remapping, URL discovery, proxy, TLS, leaf authentication or WebSocket leaf links. |
| Gateway | One reciprocal pair of TCP connections, interest-only snapshots, RS+/RS-, RMSG/HMSG, mapped request/reply, local queue priority | One global-account pair. No third-party gossip, federation, old optimistic interest mode, per-client distributed mappings, gateway credentials or TLS. |

The default Go route pool/compression **offer** can negotiate a legacy single link. This is not a Rust implementation of pooling or compression. A default Go dialer may also attempt and reject a separate dedicated system-account link. Use the explicit settings below for clean tests.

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
```

The first test command checks native behavior; Go-backed cases are marked ignored unless explicitly selected. The second tests the Rust protocol layer against a stock Go process in each connection direction. The Python check launches **two full server executables** per case, not an in-process mock: Go/Go control, Go accepting Rust, Rust accepting Go, and Rust/Rust. It verifies ordinary and queue delivery in both directions, binary headers, request/reply, auto-unsubscribe, no-responders, link monitoring and restart with surviving subscriptions. The route cases additionally test same-subject isolation between two named accounts. A passing matrix establishes these scenarios only, not 1:1 feature parity.
