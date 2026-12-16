# Local WebSocket and MQTT authorization

This slice supports ordinary static listener credentials with the same
native broker, account permissions and password/token verifier. It does
not implement operator JWTs, auth callouts, credential cookies, certificate
identity mapping, proxy-required authentication or new crypto.

## Per-listener credentials

```conf
authorization { token: "example-native-token" }

websocket {
  listen: "127.0.0.1:8080"
  no_tls: true  # Loopback example; use TLS for deployed credentials.
  authentication { user: "web", password: "example-web-password", timeout: 2 }
}

jetstream { store_dir: "./example-jetstream" }
mqtt {
  listen: "127.0.0.1:1883"
  authorization { token: "example-mqtt-token", timeout: 2 }
}
```

Use `authorization` or `authentication`, not both. Specify a nonempty
token or one nonempty username/password pair. MQTT clients send the token in
the password field with a nonempty username. Credentials apply to that
listener alone; failed credentials do not fall back to the global policy.
Without a listener credential override, the listener inherits global
authorization. Specifying a timeout alone does not override credentials.

Listener timeouts are numeric seconds. Zero or absence inherits the
server-wide auth timeout. The listener's application deadline starts after
TLS/HTTP upgrade and is checked through credential verification. The MQTT
transport continues to bound its mandatory CONNECT even without credentials.
Connection information advertises the selected WebSocket policy, without
changing what the TCP listener advertises. No listener security settings
or credential validation are inferred from HTTP headers.

## Use existing users for listener-specific access

For multiple users, define them in the normal global or named-account
`users` list. Restrict them with one of `allowed_connection_types`,
`connection_types` or `clients`, for example:

```conf
authorization {
  users: [
    { user: "tcp", pass: "example-1", clients: ["STANDARD"] }
    { user: "web", pass: "example-2", clients: ["WEBSOCKET"] }
    { user: "mqtt", pass: "example-3", clients: ["MQTT"] }
  ]
}
```

Names are case-insensitive; this subset supports only the three listener
types above. Invalid, empty and ambiguous lists are rejected. An active
listener's optional `no_auth_user` may deliberately select an existing
username eligible for that listener. Only an absent credential set selects
it; a wrong password does not. The user's account and subject permissions
still apply. No-auth NKeys, inner listener `users` arrays, mixed modes,
partial username/password pairs, and simultaneous global user lists plus
independent listener credentials are rejected. To prevent silently
widening a preexisting Rust control, a standalone global user with a
nondefault permission policy cannot be replaced by an unrestricted listener
override either. Some syntax/refusal policy is intentionally stricter
than Go's.

Listener policy changes require restart. A durable MQTT session records its
authority *class* (inherited, listener credentials, or explicit listener
guest) and existing authenticated principal. It cannot be resumed or
cleared by switching these classes. Credentials/hashes are not persisted
in the session file. Legacy inherited snapshots remain readable; a
snapshot with new authority metadata is not a rollback-compatible format.
Use a fresh Client ID when intentionally changing authority classes, or
return to the prior authority to reset the owned state.

## Reproduction

Use the same local Python requirements as the other transport fixtures.
Use known binaries from the standalone Rust checkout and the official Go
v2.15.4 source tag; optional digest inputs prevent testing the wrong build.

```sh
cargo build --locked --bin nats-server
t=crates/nats-rust-transports/tests
python3 "$t/listener_auth.py" --go /path/to/go-v2.15.4 --rust target/debug/nats-server \
  --json target/listener-auth.json
python3 "$t/listener_auth_safety.py" --rust target/debug/nats-server \
  --json target/listener-auth-safety.json
```

Native nats-py, aiohttp and Eclipse Paho clients exercise only synthetic
loopback listeners. Comparative cases cover authorized, rejected and
timeout outcomes, certificate validation with listener credentials, and
persistent MQTT restart. The strictly more restrictive Rust-only cases
are tracked separately from parity. Passing these cases is not a security
audit or full Go authorization equivalence.
