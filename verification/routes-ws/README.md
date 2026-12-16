# Integrated standalone routes and WebSocket tests · 2026-12-16

Candidate source `f8f27d35827e1ca9db6db45627b6658aacd849c7` folds the optional WebSocket extensions and negotiated route pools into the [monitor revision](../monitor/README.md). Binary SHA-256: `95eb91328dccc39e88546b690efb22af4c6c71f9d0d5d484087cce8b2951fe57`. Linux AMD64, Rust 1.85.1, Cargo locked, dev debug symbols and incremental compilation disabled. Go v2.15.4 was independently pinned and used **only** as the oracle.

## Gates and limitations

- [Combined evidence](results.json): 111 workspace tests passed plus 10 Go-backed tests run separately. The original compatibility gate is still **red**: 78/83 original and 54/54 extended probes match. Errors remain in all four direct cross-engine data/ACK handoffs and normal clustered JetStream failover. The refusal guard kept existing Go files intact; that is not interoperability.
- 65 registered CLI examples matched, 70/101 top-level settings; 13/13 alias effects and 31/31 separate live checks. These samples do not imply broad flag or config compatibility.
- [Monitor behavior](behavior.json): 13/13 matched three times; 11/13 sampled field shapes match. The remaining differences are /varz and /jsz, including the actual Rust sync-always policy. All 32 model replay pairs matched (16,000 steps on each implementation), 64 trace files checked. Prior four production Anneal source digests remain unchanged; **no untainted proof receipt**.
- [Real WebSocket checks](websocket.json): 7/7 matched in each of three runs. A plain WebSocket wire observer checked RSV1 on data frames in both directions; headers, binary payload, no-offer fallback, WSS/mTLS and origin-policy cases were also exercised. Custom response fields and RFC 7692 are opt-in. Configured compression uses yawc (MPL-2.0, published Cargo dependency) and Hyper; default WebSockets keep the original uncompressed implementation. [Compatibility boundary](../../crates/nats-rust-transports/WS-EXTENSIONS.md).
- 11 of 15 configuration admission probes agreed, up from 9. The remaining four intentional rejections are certificate mapping, mixed TLS and plaintext, and separate credentials in the WS and MQTT blocks. The real non-clean MQTT session probe matched. Original transport tests passed (8 TLS/WS, 9 clean MQTT and 14 persistent MQTT comparisons), along with nats-py Core, durable ACK restart, KV/watch/object services after forced stop and async-nats.
- All routes are **trusted isolated loopback only**; no inter-server authentication, TLS, S2 compression or JetStream replication. This is not the separate opt-in fixed-voter Raft experiment. The CLI now uses three shared routes when size is omitted or zero. Explicit `-1` requests legacy mode. A positive-width pair opens the larger width and subscriber interests choose the lane modulo the receiver's configured width. Pinned accounts require compatible lists. Cold replacement does not grant live resizing or guaranteed delivery while disconnected. See [route scope](../../crates/nats-rust-routes/README.md).

- [Full-process routing](route-summary.json): 296/296 assignments (62 Go controls, 62 Rust-only and 172 mixed), 60,992 ordered payload checks. Separately [4/4 listener cold replacements](cold-restart-widths.json): widths 2→4→1 against width 3, 768 ordered HPUB checks. The first parallel mixed-width four-node RGRG run hit a [Go localhost fixture bind collision](bind-collision-diagnostic.json); we retained the failure hash and reran the entire four-assignment group consecutively on the same binary. These are finite cases, not a coverage percentage.

## Reproduce

Use the prior [monitor commands](../monitor/README.md), [client prerequisites](../clients/README.md) and [transport requirements](../../crates/nats-rust-transports/tests/requirements.txt). Also run the following from a fresh workspace with `NATS_GO_ORACLE` set to the absolute path of the pinned Go release:

```sh
T=crates/nats-rust-transports/tests
BIN="$PWD/target/debug/nats-server"
for i in 1 2 3; do
  python3 -B "$T/ws_extensions.py" --go "$NATS_GO_ORACLE" --rust "$BIN" --json "target/ws-$i.json"
done
python3 -B "$T/transport_boundaries.py" --go "$NATS_GO_ORACLE" --rust "$BIN" --json target/boundaries.json
```

Do not use Python optimization mode for the third-party-client checks; they intentionally contain Python assertions. The configuration boundary script reports differences and is not a pass/fail release test.

For the route checks use a quiet machine, no concurrently running test suites, and the same pinned binaries. Run the scripts directly; the extra orchestration script hashes in the summary identify the recording environment only.

```sh
T=crates/nats-rust-routes/tests
mkdir -p target/route-check
check() {
  script=$1
  shift
  python3 -B "$T/$script.py" --parity parity --go "$NATS_GO_ORACLE" \
    --rust target/debug/nats-server "$@"
}
check route_pool --sizes 1 2 3 4 --report target/route-check/equal.json
check route_pool --sizes 1 2 3 4 --without-system --report target/route-check/equal-no-system.json
check route_pool --widths --report target/route-check/widths.json
check route_pool --widths --without-system --report target/route-check/widths-no-system.json
check pool_mesh
check pool_mesh --four
check pool_mesh --mixed-widths
check pool_mesh --mixed-widths --four
check mesh
check mesh --all-four
check route_cli
check live_servers --topology all
python3 -B "$T/route_restart_widths.py" --go "$NATS_GO_ORACLE" --rust target/debug/nats-server
```
