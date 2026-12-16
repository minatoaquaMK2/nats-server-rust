# Native NATS transport adapters

This crate implements part of the nats-server v2.15.4 transport behavior. It
does not start a second server or load the Go binary. The Rust broker owns
authentication, subjects, limits, account routing and listener lifecycle.

## What was exercised

* **TCP/TLS:** plaintext INFO followed by a required TLS upgrade, TLS-first
  with encrypted INFO, and the timed `handshake_first: auto` choice of order.
  The timeout changes only INFO ordering, never whether TLS is used. rustls
  accepts a PEM server chain and matching key. Client certificate verification
  (`verify: true` or `verify: optional`) requires an explicit `ca_file`.
  TLS 1.2 and 1.3 are enabled; `min_version: "1.3"` restricts to TLS 1.3.
* **WS/WSS:** the NATS byte stream uses binary output; inbound bytes can
  span continuation frames and messages. HTTP origin checks apply to
  browser requests. Same-origin and allowed-origin restrictions both apply
  if both are configured. Dedicated clients may omit Origin, so it is not
  authentication. Plain WS requires explicit `no_tls: true`. WSS performs
  TLS before HTTP upgrade; NATS INFO is sent only after the upgrade. See
  [response headers and optional compression](WS-EXTENSIONS.md).
* **MQTT 3.1.1:** standalone clean and [bounded persistent sessions](MQTT-PERSISTENT.md). Verified local QoS 0/1/2
  publish/subscribe, NATS header/body interoperability, wildcard matching,
  unsubscribe, retained replacement, restart and deletion, and mutual TLS.
  The broker reuses its normal authenticated client dispatch path. Inbound
  QoS 2 is staged per session and delivered on PUBREL. The pure decision
  function in `src/mqtt/decision.rs` and duplicate/retry tests cover the
  packet-ID transition, not system-level durability or exactly-once delivery.
  A standalone JetStream-enabled configuration is required. Retained
  snapshots are in a Rust-specific `mqtt-rust-v1` directory under the store
  root, not in a Go JetStream file. Use a fresh, dedicated directory.

## Boundaries

No mixed plaintext/TLS NATS listener, automatic certificate identity mapping,
OCSP, custom ciphers/curves, full certificate/store option matrix or exact Go
TLS diagnostics. No NATS no-masking extension, cookie credentials,
separate WS authorization, MQTT-over-WS
or leaf-over-WS. The standalone MQTT subset does not implement replicated
sessions, MQTT 5, encrypted payload storage, JetStream-compatible
MQTT persistence, or distributed QoS guarantees. Non-clean sessions require a local standalone account with no imports or mappings.
Unsupported configuration is rejected rather than silently
disabling a requested policy. A successful round trip is not feature parity.

## Repeat locally

From the Rust server workspace, with Python 3.11+ and the OpenSSL CLI:

```sh
cargo test --locked -p nats-rust-transports
cargo build --locked --bin nats-server
python3 -m venv .venv-interop
t=crates/nats-rust-transports/tests
.venv-interop/bin/python -m pip install -r "$t/requirements.txt"
.venv-interop/bin/python "$t/client_interop.py" --server target/debug/nats-server --json target/transport.json
.venv-interop/bin/python "$t/mqtt_interop.py" --server target/debug/nats-server --json target/mqtt.json
```

Run the same two scripts with `--server` pointing to a separately verified
upstream v2.15.4 executable and different JSON paths for an independent
reference. Each script uses temporary keys, data and loopback-only listeners.
The Python clients are unmodified. Their reports identify the executable by
SHA-256; the tests do not count work from one executable as evidence about a
different build. The Go binary is a test reference, not a runtime dependency.
