# Write deadline policy · native client writer

Product source `022f19f805669682cc8485967249d76d48d4e960` (tree `e7232056634cbda48455ff3a9a2461e862c88314`), Linux amd64 binary SHA-256 `eafd12760c72fd33d7cce55a1b609cde476c9277cbc6b10be5d3278d19516007`. Go reference v2.15.4 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`. Build: Rust 1.85.1, locked dependencies, incremental and debug information off. This branch follows [the CONNECT and server-property gate](../config-behavior/README.md).

## What changed

A write deadline is not a transaction boundary. A prefix may have reached the socket and another application must not be told that nothing happened. The [writer](../../src/write_budget.rs) moves its cursor after every accepted write, before another await. It applies one deadline to the remaining write and flush, not one timer per successful syscall.

- With `write_timeout: "close"`, `"default"`, or no explicit policy, the client writer closes on expiry. The explicitly named `close` and `retry` policies are visible in `/varz`. Changing the effective mode requires a restart.
- With `"retry"`, a timed-out attempt can resume **only** if that attempt progressed and the session remains active. A fully accepted frame with a pending flush can retry its flush but must not encode or send the frame again. Zero progress closes even when an earlier attempt had written bytes. A hard I/O error is terminal.
- A timeout updates the active client's server and account slow-consumer counters. A terminal timeout records `Slow Consumer (Write Deadline)` in closed connections and the disconnect advisory. Dropping a partly written frame releases only its own pending-byte charge.

This is the NATS client path. It does not change inter-server route, gateway, leaf, MQTT or TLS-handshake timeout policies. Delivery is not acknowledged by a successful socket write. No guarantee about arbitrary kernel schedules, subscriber delivery or Go buffering strategy is implied.

## Evidence and gaps

- The [loopback fixture](../../parity/write_timeout.py) compares reload verdicts and real TCP behavior against the pinned Go server. [Earlier binary](timeout-before.json) 3/11, all three malformed options; [run 1](timeout-1.json), [run 2](timeout-2.json), [run 3](timeout-3.json) **11/11 each** with byte-identical observations. One fixture stops reading a 6 MiB binary frame, then drains it after the first recorded deadline. It requires the complete original payload, the following frame in order, and a successful PING. Another deliberately does not drain until closure. Deadline counts for a persistent stall can vary with TCP buffering; the control requires more than one event and agreement between server, client-type and account counters. Even when closed, the observed partial body must be an exact nonempty prefix. No network retry of a failed test.
- Six virtual-clock unit tests cover successive partial writes, one-stall termination, session veto, flush-only retry, ordinary I/O errors and cancellation. [Compiled table](truth-table.json) checks all two-Boolean inputs and rejects a disjunction mutation on both asymmetric rows. This is not a Lean result. [Both Anneal profiles](../PROOFS.md) stopped at OS containment on all six production selections. [Captured MIR provenance](capture.json) matches the six actual source digests in each profile, but capture alone does not check a theorem. The [new proof request](../write-timeout/README.md) is limited to eligibility, not async I/O or the broker.
- [Combined result](results.json): 127 workspace tests plus ten Go-backed mixed tests. The sole inventory change was `write_timeout`; now 74/101 configuration examples and 65/65 CLI examples. The [preceding 25 config effects](effects.json) still match. Monitor shapes remain 11/13. Transport, WS compression, clean and resumed MQTT, public archive 3/3 and redelivery 8/8 were retested on this binary.
- 32/32 model pairs matched, 16,000 steps validated across 64 logs. The independent baseline and extension remain **78/83 and 54/54**. Four direct filesystem/ACK handoff cases and ordinary replicated JetStream failover are unsupported. These counts are different scopes, not an overall compatibility percentage. Route stress variants on earlier binaries have not been reassigned to this digest.

## Reproduce

Follow the [prior build prerequisites](../routes-ws/README.md), [inventory and replay commands](../config-behavior/README.md) and [transfer commands](../snapshot-durable/README.md). The TCP fixture expects loopback socket buffering smaller than one 6 MiB frame. It treats a reference that never experiences backpressure as an inconclusive error, not a pass.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked --bin nats-server
cargo test --locked --lib write_budget::tests
python3 -B verification/write-timeout/truth_table.py --report target/truth-table.json
for i in 1 2 3; do
  python3 -B parity/write_timeout.py --go "$NATS_GO_ORACLE" \
    --rust "$PWD/target/debug/nats-server" --report "target/deadline-$i.json"
done
```
