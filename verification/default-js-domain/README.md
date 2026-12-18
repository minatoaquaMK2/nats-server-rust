# Legacy default JetStream domains

The top-level [`default_js_domain`](https://docs.nats.io/reference/config/)
maps existing accounts to default domains in non-operator configurations.
It is a compatibility feature: the pinned server warns when there are
entries. A change to this map requires a restart. Adding even an empty
map differs from leaving it unspecified during `--test_reload`.

For example, `default_js_domain: {"$G": "HUB"}` maps the following client
publications once in the publishing account:

| Before | After |
| --- | --- |
| `$JS.API.INFO` | `$JS.HUB.API.INFO` |
| `$KV.B.k` | `$JS.HUB.API.$KV.B.k` |
| `$OBJ.B.C.id` | `$JS.HUB.API.$OBJ.B.C.id` |

A top-level `mappings` block replaces the automatic global mappings.
Named account mappings can coexist with ordinary application mappings.
Empty domain values leave the publication unchanged. Explicit domains,
ACK subjects and ordinary traffic are not recursively rewritten by this
option. The implementation installs subject mappings during config loading;
it makes no change to the connection handshake, isolation or storage.

## Reproduce

With Python 3.11+, nats-py 2.17.0, and the pinned official Go v2.15.4
Linux x86-64 binary in `GO_NATS`, from the repository root:

```sh
cargo build --locked --bin nats-server
python3 -B -O verification/check.py --track clients --only default-js-domain \
  --rust target/debug/nats-server --go "$GO_NATS" --rounds 3 \
  --out target/validate-domain-fresh
cargo test --locked --lib default_domain_tests
```

The fixture uses disposable loopback processes. The first seven cases use
normal Core publication and delivery to inspect subject names and headers;
one checks four CLI reload decisions. The last three test a real
[leaf tree](https://docs.nats.io/learn/topologies/leaf-nodes) with a legacy
application client that does **not** specify a domain:

    nats-py → client-facing leaf (Go control / Rust candidate)
            → Core-only branch (Go) → JetStream HUB (Go)

Each test starts its own topology and fresh store. It confirms an explicit
domain works as a readiness control before testing default routing. The
stream case checks remote state, PubAck and byte content at the client and
the hub. Key-value and object cases create and write through the default
client and independently read the result at the hub. These upstream
processes are fixtures only; the Rust product never starts Go.

This exercise does **not** validate a direct Rust-to-JetStream leaf
handshake, a Rust JetStream hub, operator identities, replicated storage,
or all overlapping user mapping combinations. In particular the existing
Rust leaf handshake does not support a direct JetStream-enabled peer.
No raw-store, Raft or formal-verification gap is closed by this test.

## Evidence

- [Pinned control](go-controls.json), [before](before.json),
  [first candidate run](first.json), [three registered rounds](registered.json).
  The original binary rejected the setting in all 11 cases; the new one
  matched 11 distinct cases in four runs (44 comparisons, not 44 features).
- [Merged report](summary.json): 162 Rust tests passed, none failed, 10
  ignored. The 83+54 [fixed](baseline.json) [cases](extended.json) have the
  same 132 observations as before and the same five gaps. [Refusal](guard.json)
  is separate from raw-store interoperability.
- [Config inventory before](surface-before.json) and [after](surface-after.json):
  76 → 77 of 101 matched. The only change was the neutral empty domain map;
  the 24 other config examples still fail, so this inventory exits nonzero.
  All 65 CLI aliases were accepted for their tested examples.
- Source was restored from the archive of `bd4101c`, with exact original Git
  tree `9fa4939ae703646a6e26b51a9317453cf2e6ed8b`, not its original parent
  chain. The local snapshot root explicitly records this distinction. See
  [manifest](manifest.json). Run `python3 -B -O verification/default-js-domain/verify.py`
  to audit the archived run and its input hashes **at this checkpoint**;
  use the live entry point above to evaluate subsequent source versions.
