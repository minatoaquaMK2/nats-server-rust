# CONNECT byte budgets and server properties

Isolated Linux amd64 comparison against [nats-server v2.15.4](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87). Source `ba0ea07b316477d5fa2819f31f8f1588e03af0c2`; Rust 1.85.1, locked dependencies; candidate SHA-256 `65fbf18383b25b033bd8e71792068dd2e48dd109f776f50aaf2fd55d888106ee`. The previous candidate was [c457c182](../snapshot-durable/README.md). The Go executable is a test reference only.

## Behavior, not just admission

The [same 25 fixtures](../../parity/config_effects.py) against both revisions moved from [7/25](effects-before.json) to [25/25](effects.json). Seven prior matches only established that malformed configurations were rejected. The valid behavior needed separate checks. Each launch uses fresh loopback endpoints. The tests require the *expected behavior* from the official reference too, so a shared failure does not count as a match.

- `max_connect_line` caps the CONNECT **argument in bytes**, excluding the verb, separators and line terminator. Zero inherits the ordinary limit; an explicit value can be larger or smaller. Tests vary the byte count around the boundary, including UTF-8 and an 8 KiB argument. The response above the limit is an error and the socket closes. An additional codec test tries every split of a short frame. This change concerns incoming client CONNECT only. Route and gateway framing and the operator, auth-callout and post-quantum auto-expansion are not claimed.
- `server_tags` accepts a string or array of strings. The server trims and lowercases labels, drops empty entries and preserves first occurrence. `server_metadata` is a map of string values with case-sensitive keys. The [tests](effects.json) inspect `/varz`, authenticated SYS VARZ, tenant user info and account CONNECT/DISCONNECT envelopes; ordinary client INFO does not receive these fields. Monitoring is unauthenticated by default: **do not put secrets in tags or metadata**.
- Fan-out filtering on this server matches every requested tag. For authenticated SYS probes a missed tag means no reply, not a synthetic 503. Malformed filter cases compare the 400 status, not the exact Go decoder wording. No distributed placement, JetStream domain implementation or operator mode is implied.
- A real SIGHUP changes the observed labels on an already-connected system client, suppresses the old filter, accepts the new one and updates the fresh client CONNECT byte boundary.

## Regressions

[Combined result](results.json): 121 workspace tests, plus the ten Go-backed mixed tests. Fixed reference checks: 78/83 baseline and 54/54 extended; the same five known failures remain direct Go/Rust store and ACK sharing (four), plus standard clustered JetStream failover (one). The model replay matched 32/32 pairs (16,000 steps, 64 operation logs). The option inventory had 65/65 CLI and 73/101 top-level examples; the **only** three status changes were the fields above. Alias behavior 13/13 and live effects 31/31, monitor behavior 13/13 in three rounds, sampled shape 11/13. These are separate projections, not a repository-wide compatibility percentage.

The report includes the ordinary clients, TLS, WS, MQTT, previous [standalone transfer and redelivery](../snapshot-durable/README.md) gates, and remaining transport/config gaps. Four admission examples still differ. No clean formal verification: the five selected source hashes remain unchanged; the [prior strict and contained-alpha policies](../PROOFS.md) both stopped at OS containment. There is no proof of the new parser or system filtering.

## Reproduce

Use the [prior build prerequisites and reference binary](../routes-ws/README.md) and the [snapshot script commands](../snapshot-durable/README.md). From the repository root:

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked --workspace
cargo test --locked -p nats-rust-routes --test mixed -- --ignored
G="$NATS_GO_ORACLE"
R="$PWD/target/debug/nats-server"
python3 -B parity/config_effects.py --go "$G" --rust "$R" --report target/config-effects.json
python3 -B parity/option_surface.py --go "$G" --rust "$R" --report target/config-inventory.json
python3 -B parity/matrix.py --go "$G" --rust "$R" --out target/config-matrix
```

Expect nonzero exit codes from the last two commands until every measured example matches. The focused command should exit zero. No fallback, skip list or translation of rejected options into accepted no-ops.
