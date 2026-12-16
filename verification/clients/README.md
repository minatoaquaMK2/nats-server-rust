# Independent client acceptance

Tests target loopback and use existing unmodified libraries. Give the same commands the reference Go and candidate Rust executables. No production service or external test endpoint is contacted.

```sh
python3 -m venv .venv
.venv/bin/pip install 'nats-py==2.17.0'
.venv/bin/python official_client.py /absolute/path/to/nats-server
cargo build --locked --manifest-path rust-client/Cargo.toml
.venv/bin/python run_async_nats.py /absolute/path/to/nats-server
.venv/bin/python official_jetstream.py /absolute/path/to/nats-server
```

Rust client package is `async-nats = 0.53.0`, with dependency versions fixed by `Cargo.lock`. Run the last test only for a candidate claiming independently usable single-node file-backed JetStream. It checks storage and consumer state after an orderly same-implementation process restart, **not** unclean crash, persistence under power loss, Go on-disk compatibility, cluster behavior or scale.

`async-nats::Client::flush` only completes the local connection flush; cross-connection subscription tests use a negative request round trip to prove the server processed earlier subscriptions before another connection publishes. The original candidate incorrectly rejected `null` in optional CONNECT fields emitted by this library, a defect not caught by the first raw-wire set.
