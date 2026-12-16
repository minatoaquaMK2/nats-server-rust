# WebSocket response headers and compression

Both settings apply to NATS over WebSocket. They do not change the TCP
listener, switch credentials, or enable MQTT or leaf protocols over WebSocket.

```conf
websocket {
  listen: "127.0.0.1:8080"
  no_tls: true  # Local example. Configure TLS instead for WSS.
  headers {
    "X-Deployment": "local"
  }
  compression: true
}
```

## Response fields

`headers` is a string-to-string map. Response fields are sent only on an
accepted upgrade, not on a denied origin or other handshake failure. Names
and values are validated before use; duplicate case-insensitive names and
HTTP controls are rejected. Upgrade/framing fields, `Host`,
`Nats-No-Masking`, `Sec-WebSocket-*` and authentication/cookie fields are
reserved. The Rust adapter also rejects some headers Go accepts, including
`Transfer-Encoding`. The custom header section is limited to 32 fields
and 8 KiB including separators. Do not put secrets in response fields.

## Compression

`compression` (also `compress`) defaults to false. The usual uncompressed
listener uses the existing tokio-tungstenite path. **Only** a listener with
compression enabled uses the Hyper HTTP/1.1 upgrade adapter, with the same
TLS wrapping and origin checks. Once upgraded, the broker still validates
NATS credentials. If no recognized extension is offered, the connection
remains uncompressed. Negotiated connections use RFC 7692 permessage-deflate
with both client and server context takeover disabled and default windows.

The existing WebSocket limit bounds incoming wire frames, inflated frames
and assembled messages; the decoded limit is exclusive on the opt-in path.
The existing broker PUB body limit and transport handshake timeout are
unchanged. No changes are made to TLS verification. Negotiation outside the
ordinary offers tested here, HTTP/2, and optional no-masking behavior are not
claimed to match Go.

The opt-in path uses upstream `yawc` 0.5.0 (MPL-2.0), without its TLS or
HTTP/2 features, via its published Cargo package. This adds dependencies;
we do not implement our own deflate algorithm or fork the dependency.
Cargo.lock records the package checksums. The [library source](https://github.com/infinitefield/yawc/tree/1c0c836bf791db4df31f66e42d5b6c3d8103b247)
and [RFC 7692](https://www.rfc-editor.org/rfc/rfc7692.html) describe the
framing and window behavior.

## Regression checks

Use the same Python requirements as the other transport fixture:

```sh
cargo test --locked -p nats-rust-transports
cargo build --locked --bin nats-server
python3 crates/nats-rust-transports/tests/ws_extensions.py \
  --go /path/to/go-nats-server-v2.15.4 --rust target/debug/nats-server \
  --json target/ws-extensions.json
```

Use `--expect-go` and `--expect-rust` to pin both binaries by SHA-256.
The fixture tests real aiohttp and nats-py clients, fresh loopback
listeners, and a byte-transparent RSV1 observation in both directions.
It checks negotiated and unnegotiated WS, WSS with mTLS, normal headers,
refused reserved headers, origin checks and unchanged NATS authentication.
Separate Rust tests assert ordinary binary frames and compressed
continuations obey the configured decoded message cap.
