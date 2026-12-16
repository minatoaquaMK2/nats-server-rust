# Standalone public stream transfer · first gate

Source `dfc2295e699cd71194dcdab57c1100f758ce8183`, Rust executable SHA-256 `a9465d4b5df2d93486ea91cfaba13e0d07c949599a51a5f7e51e681b454aa3ae`, linux/amd64, Rust 1.85.1, Cargo locked, development symbols and incremental compilation disabled. This is a separate source revision on top of the [route and WebSocket gate](../routes-ws/README.md); the latter's broad routing matrix was **not** repeated here. The Go reference was the published v2.15.4 Linux AMD64 executable, not part of the product.

## What was actually exercised

- [Three official-client runs](go-snap.json), **each in both directions**, transferred a small plain standalone file stream over public JetStream API subjects. After a successful final response the receiver was forcibly stopped, reopened, and checked for headers, binary data, nanosecond timestamps, interior and trailing sequence holes, deduplication and next sequence. Deliberately corrupt Go framing did not install a stream. **No consumer state** was sent in this comparison.
- [Three Rust-to-Rust native archive runs](native-snap.json) also checked a durable cursor, ACK floor and pending state across a forced restart, invalid archive rejection without installing or replacing a stream, and session cleanup.
- [A separate regression](owner.json) checked same-inbox Core traffic before and after a targeted transfer, with the sublist cache on and off, plus cancellation on accepted re-CONNECT. Early integration `3f28a824` incorrectly swallowed ordinary `$JS.SNAPSHOT.app` publishes with JetStream both off and on. The fixed broker reserves only its own nonce-shaped controls in JetStream-enabled accounts. The matching Go and Rust Core cases cover three ordinary subjects, both modes, three rounds.
- **[The existing independent transfer comparison](snapshot-check.json) still failed 3/3** at this stage, without changing its inputs. With separate requester and receiver sockets the two Rust-source tests timed out, while a Go archive carrying a durable returned an explicit unsupported-image error in Rust. These cases are distinct from the above same-connection tests. See [wire contract and limits](../../parity/SNAPSHOT-TRANSFER.md) and [independent fixture](../../parity/SNAPSHOT.md).
- [Combined regression record](results.json): 115 workspace tests plus 10 separate live mixed tests. Fixed compatibility suite 78/83, extended 54/54. No raw storage interchange or normal clustered JetStream failover, and no Raft extension in this revision. Sampled shapes and behavioral checks are not a guarantee of monitoring equivalence. Source digests do not constitute untainted Anneal receipts.

**[Model replay attempts](replay-history.json):** **no complete clean run**. All three unchanged full attempts returned exit 2 with 31 matching pairs and a timeout in the Go reference. The omitted comparison in each run never reached Rust: stream seed 7 (publish), cumulative ACK seed 2026 (ACK), then stream seed 7 again (purge). Each affected pair separately matched three isolated 500-operation repeats. Across the attempts every pair matched at least once, with completed pairs' raw input logs checked byte-for-byte. This does not turn the three failed full campaigns into a passing gate; the root cause of the timeouts is unresolved.

## Reproduce

Use the pinned binaries and Python packages from the [prior verification](../routes-ws/README.md), relative to the repository root. Each suite creates disposable loopback test processes and fresh stores. Keep these tests serial; do not substitute any running or production directory.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --workspace --locked
cargo test --locked -p nats-rust-routes --test mixed -- --ignored
R="$PWD/target/debug/nats-server"
G="$NATS_GO_ORACLE"
python3 -B tests/snapshot/owner_scope.py "$R" "$G" --repeat 3 --report target/check-owner.json
python3 -B tests/snapshot/public_api.py "$R" --repeat 3 --report target/check-native.json
python3 -B tests/snapshot/go_interop.py "$R" "$G" --repeat 3 --report target/check-go.json
# Expected nonzero on this first-stage source. Keep all three failures visible.
python3 -B parity/snapshot_check.py --go "$G" --rust "$R" --report target/check-transfer.json
```
