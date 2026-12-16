# Listener authority and cross-feature checks

Source `bb7868b27b82f0768b9b02bf4155f650908248f3` (tree `9e497739da2d86af2d643b882cfd737184460c15`), built offline on Linux amd64 with Rust 1.85.1 and locked dependencies. Candidate SHA-256 `b4b3030000dba2d3c1cc04e1952c3887c4e58f7b58bcaeb79e4ac8da70f9821d`. Go v2.15.4 reference SHA-256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`. [Integration manifest](listener-merge.json) records the earlier listener slice, original base, the [preceding native revision](../deadline/README.md), per-file checksums, and one adjacent insertion resolved by retaining both the listener checks and CONNECT budget validation. No Go component is part of the product.

## Scope

- [Configuration, examples and limitations](../../crates/nats-rust-transports/LISTENER-AUTH.md). WS and MQTT use the global authorization policy unless a supported listener override has been configured. A timeout alone preserves the inherited credentials. Selecting an existing guest is explicit and limited to an eligible username. An active override does not retry failed credentials under the global authority.
- The implementation selects the actual listener for INFO, login, account and permission checks. It validates the same authority at registration and at admission. A policy change requiring restart cannot be silently applied as a reload. The TCP listener does not become more permissive because a WS or MQTT override exists.
- MQTT persistence records the authority class, not a user secret. A previously inherited client cannot be resumed or cleared under a newly independent authority. This is intentionally stricter than simple name equality, and is not an upstream store-format guarantee. Use isolated current-version stores.
- Only the documented static credentials, per-listener guest and permitted connection-type subset is covered. This does not implement operator JWTs, callouts, identity mapping, proxies or general mixed-mode TLS. It is not an end-to-end security audit.

## Evidence

[Before](listener-before.json) the additive listener fixture matched only the configuration-conflict case. The same oracle and unchanged fixture produced **11/11 matches** on [run 1](listener-1.json), [run 2](listener-2.json), and [run 3](listener-3.json). Each uses real nats-py, aiohttp and Paho clients; controls include explicit credentials and guests, inheritance, listener-specific deadlines, mTLS and persistent MQTT restart. The [Rust-only checks](listener-safety.json) require eight invalid configurations to be rejected and ensure that a valid new authority cannot take over old MQTT state. These controls are not counted as Go matches.

The [composition test](../../tests/snapshot/listener_scope.py) was first run on the Go reference alone. [Three](scope-1.json) [independent](scope-2.json) [rounds](scope-3.json) then matched on both programs:

1. The same WS listener negotiates permessage-deflate with both no-context flags, returns a configured response header, and exchanges binary messages with a TCP connection that uses a different static credential. Separate nats-py connections then use this configured listener for receipt of a TCP-requested archive and upload it over WS to the same isolated test server after removing only the fixture stream. TCP reads back the restored headers, bytes, timestamp, gaps, durable pending count, ACK floor, next sequence and deduplication result. Compression negotiation and archive transfer are distinct subchecks; this is not a claim that nats-py compressed the archive.
2. An explicitly configured WS guest resolves to account A. Both A and B publish to the same subject, using per-connection self-delivery barriers. The WS subscriber must receive exactly the ordered publications from A.

The [transport boundary suite](boundaries.json) now matches 13/15 configuration examples, up from 11/15. Certificate mapping and simultaneous plaintext/TLS admission still differ. The separate MQTT persistence example continues to match.

[Combined result](results.json): 128 workspace tests plus ten Go-backed mixed tests. The prior [25 configuration effects](effects.json), [11 deadline checks](timeout-1.json) in each of three rounds, 32/32 trace pairs (16,000 modeled steps, 64 operation logs), ordinary release-client checks, WS compression, clean and persistent MQTT, [three public transfer checks](snapshot-check.json) and [eight redelivery scenarios](redelivery.json) were rerun on this digest. The inventory remains 65/65 CLI, 74/101 top-level config examples, 13/13 aliases and 31/31 live options. Sampled monitoring schemas remain 11/13. The fixed compatibility suite is still **78/83 and 54/54**; the unresolved cases are ordinary replicated JetStream failover and four direct Go/Rust filesystem or ACK handoffs. The opt-in Raft and raw store experiments remain separate. The [six earlier Anneal requests](../PROOFS.md) still refer to unchanged leaf hashes and both policies stopped at OS containment; no listener logic or full system has been formally verified.

## Reproduce

Use the [client requirements](../../crates/nats-rust-transports/tests/requirements.txt) and a pinned reference as in the [earlier integration gate](../routes-ws/README.md). The fixtures need Linux loopback networking, Python 3.11+ with assertions enabled and OpenSSL. Copy the standalone executable before tests, since test-only Tokio features can affect the other build artifact.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cp target/debug/nats-server target/native-listeners
cargo test --locked --workspace
cargo test --locked -p nats-rust-routes --test mixed -- --ignored
G="$NATS_GO_ORACLE"
R="$PWD/target/native-listeners"
T=crates/nats-rust-transports/tests
for n in 1 2 3; do
  python3 -B "$T/listener_auth.py" --go "$G" --rust "$R" --json "target/listeners-$n.json"
  python3 -B tests/snapshot/listener_scope.py --go "$G" --rust "$R" --report "target/stack-$n.json"
done
python3 -B "$T/listener_auth_safety.py" --rust "$R" --json target/listener-policy.json
python3 -B "$T/transport_boundaries.py" --go "$G" --rust "$R" --json target/boundaries.json
```
