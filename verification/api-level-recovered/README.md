# Reconstructed JetStream minimum protocol level

New runtime source `64cf76f33ce64eddbed901a6dfa3d8597429fe09`, based on
the [reconstructed and tested Consumer PAUSE checkpoint](../consumer-pause-recovered/README.md).
New independent Linux binary SHA-256
`86fa0c3ea2979ee3d591af1b2169bb490445049542d810bf40c972ff4e88d6cd`.
This is not a recovery of the original pre-reset `cef77b8` bytes.

The supported JetStream handlers now check `Nats-Required-Api-Level` against
one shared advertised value (5). For this protocol field the pinned Go
reference selects the first exact-case key, accepts signed integer decimal
text in its linux-amd64 range, and rejects malformed or unsupported minima.
Supported ordinary management requests use the typed JSON error 412/10185;
direct reads and pull NEXT use the NATS status header. Normal envelope and
handler admission precedence are applied before dispatch. The server does
not automatically retry an operation with a weaker contract. This is a
protocol boundary, not a claim that all API level-5 operations exist.

This recovered gate deliberately measures **ordinary reads** and a supported
client round trip. It does not make claims about bulk mutation, API misuse,
unsupported feature subjects, external stores, mixed-Go JetStream Raft,
or all possibilities of JSON decoding.

## Evidence on the new candidate

- [Before](before.json) vs [round 1](level-1.json), [round 2](level-2.json),
  [round 3](level-3.json): all four Go control groups were healthy both
  before and after. The previous reconstruction differed on all four; the
  new one matches all four in each round. The four groups cover 19 header
  examples, eight management reads, two direct reads and precedence.
- [One unmodified nats-py 2.17.0 pair](client.json) exercises compatible
  stream/consumer setup, explicitly refused future minimum on read,
  compatible reads, ordinary binary publish/header round trip, restart and
  AckSync. First sequence and durable ACK floor are 1.
- JetStream crate: 30 Rust tests passed. Fixed [baseline](baseline.json) +
  [extended](extended.json): **132/137**, all 132 previously matching
  observations unchanged. Four raw-store interop and one normal clustered
  R3 failover case remain unmet. [Refusal](guard.json) is not interop.
- [Manifest](results.json) binds inputs and check outputs. No accepted formal
  result was generated for this reconstructed parser/handler boundary.

## Reproduce locally

[The server toolchain](../../README.md#try-it-locally), Python 3.11+, nats-py 2.17.0, exact official NATS v2.15.4 Linux
amd64 reference, and disposable loopback fixtures only:

```sh
: "${NATS_GO_ORACLE:?point to the pinned Go binary}"
cargo build --locked
cp target/debug/nats-server target/level-candidate
cargo test --locked -p nats-rust-jetstream
for i in 1 2 3; do
  python3 -B parity/recovered_level_reads.py --go "$NATS_GO_ORACLE" \
    --rust target/level-candidate --report "target/recovered-level-$i.json"
done
python3 -B tests/snapshot/recovered_level_client.py --go "$NATS_GO_ORACLE" \
  --rust target/level-candidate --report target/level-client-fresh.json
# Current fixed panel intentionally exits 1 while five gaps remain.
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" \
  --rust target/level-candidate --out target/level-fixed-fresh
python3 -B verification/api-level-recovered/verify.py
```

The last line checks only this package's offline receipts; it does not
rerun live checks. The previous PAUSE source-bound verifier belongs to its
own archive and is not expected to verify modified runtime paths here.
