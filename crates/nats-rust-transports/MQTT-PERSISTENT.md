# Local persistent MQTT 3.1.1 sessions

This is a bounded standalone parity slice, not a replacement for the Go
server's full MQTT and JetStream implementation. No extra MQTT listener,
Go binary, port bridge, or external service is used. Existing clean
sessions still serve QoS 0/1/2 and don't create persistent session rows.

## Behavior

* A non-clean CONNECT requires a nonempty client ID. First connection returns
  `session_present=0`, reconnect returns 1. A successful clean connection for
  the same authenticated ID discards the old state and returns 0.
* Resume restores subscriptions, negotiated QoS and each outbound packet ID.
  MQTT-originated QoS 1/2 deliveries matching persisted subscriptions queue
  both while connected and offline, including distinct deliveries for
  overlapping filters. QoS 0 and ordinary native NATS publications are
  live-only. First sends have DUP=0; unacknowledged PUBLISH retries have DUP=1.
  An exchange already waiting for PUBCOMP resumes with PUBREL, not PUBLISH.
* Incoming QoS 2 staging is saved before PUBREC. Resumed PUBREL consumes the
  stage in the same snapshot transaction as queuing its durable MQTT
  recipients. A repeated PUBREL does not enqueue a second delivery.
* Persistent state is isolated by authenticated account and client ID and is
  bound to the authenticated principal and authentication class. Resume
  rechecks current permissions before use, including queued message subjects.
  Clean reset is available to the owning principal when a revoked subscription
  prevents resume. In a collision, the new generation owns the session and
  actions from the superseded connection cannot clear its state.

## Limits

* Non-clean sessions require JetStream enabled and a standalone local
  account setup with no subject mappings, stream/service imports, or
  cluster/leaf/gateway topology. Unimplemented paths are refused, not silently
  accepted. Some policy refusal details and packet timing differ from Go.
* Session data is a Rust-only `mqtt-rust-sessions-v1/state.json` snapshot
  beside the existing retained store. It cannot migrate or read Go's data
  format. A local advisory lock prevents multiple process writers; an invalid
  snapshot fails startup. Private payloads are not encrypted at rest and are
  subject to OS file access permissions.
* A global bound of 1,024 sessions and 48 MiB of estimated encoded state,
  with 4,096 filters, 4,096 queued/in-flight outbound messages, and at most
  4,096 staged inbound messages per session, reserves finite resources.
  Existing per-session MQTT inflight configuration can set a tighter limit.
  Exhaustion does not ACK a publication that was not stored. Capacity limits,
  backpressure and retry timing are not claimed to match Go.
* Fsync and atomic snapshot replacement happen on mutation before acknowledging
  durable work. Snapshot commits are intentionally simple and serialized;
  this is not a Go-scale performance design. Native NATS fan-out, JetStream
  commands and the separate retained-message store are not transactionally
  coupled to the session snapshot. No claim covers process failure between
  those subsystems, power loss, or exactly-once end-to-end delivery.
* No replicated sessions, cross-node takeover, MQTT 5, arbitrary header
  promotions from native NATS into durable MQTT, session-expiry extensions,
  or full Go operational/monitoring parity.

## Reproduce

From the Rust workspace, using a Go reference built from authentic
`nats-server` v2.15.4, Python 3.11+ and the transport test dependencies:

```sh
cargo test --locked --lib mqtt_server
cargo build --locked --bin nats-server
t=crates/nats-rust-transports/tests
python3 "$t/persistent_interop.py" --go /path/to/go-nats-server \
  --rust target/debug/nats-server --json target/mqtt-persistent-evidence.json
```

Pass `--expect-go-sha256` and `--expect-rust-sha256` to lock a known
candidate pair. The fixture copies each executable before running, records
the copies' hashes, and does not count a failed Go calibration or a matching
error as a pass. It uses disposable directories, valid protocol exchanges,
loopback-only listeners, and unmodified Eclipse Paho. Its hard-stop case
terminates its own local fixture process after acknowledged work; it is not a
power-loss durability test.
