# Standalone monitoring increment · 2026-12-16

This increment is based on the standalone CLI checkpoint (726559c), **not** the opt-in replicated experiment. Comparison against the official Go release v2.15.4 remains incomplete. [Machine-readable results](results.json) bind the Linux x86-64 candidate and Go binaries, relevant source digests and separate checks. Rebuilding in a different directory may change the binary digest.

* [Response shapes](../../parity/MONITOR_INCREMENT.md): 11 of 13 identical field-path/type sets, up from 4 of 13. Two fresh servers per implementation per path. Missing Go runtime counters are not emulated. A shape match says nothing about subscription counts or field values.
* [Behavior](behavior.json): 13 of 13 projections matched in each of three independent runs. Observations include filtered account imports, live and default-suppressed fields, binary HPUB byte and message counts across separate route, gateway and leaf pairs, an idle writer queue, an active cache, cache disable switches, process counters, consumer details and the standalone no-Raft response. These are **not** additional cases in the baseline.
* Workspace: 107 passed, 10 external tests run separately and passed. The 1,000-consumer default is enforced for new ordinary consumers when there is no positive stream cap. A native test fills all 1,000 slots, reopens an existing consumer, checks error 10026 on overflow, deletes one and creates a replacement, then repeats with an explicit lower stream limit.
* Baseline still fails (78/83): four direct Go↔Rust data/ACK handoffs and standard Go-compatible replicated failover. Extended 54/54. Refusal of foreign stores is a separate check, not compatibility. CLI legal examples 65/65; top-level configuration examples 70/101; alias runtime checks 13/13; separate live effects 31/31.
* Replay: 32 traces, 16,000 modeled steps per implementation; all 64 logs compared byte-for-byte. Lifecycle advisories, nats-py Core, JetStream restart, KV, watchers, object store, async-nats, 8 transport checks, 9 clean MQTT and 14 persistent MQTT comparisons passed. The Python Core fixture now sends a self-echo behind SUBs before cross-client publishes, avoiding the client's pending-write race. The four previous captured production leaf source hashes are unchanged. **No untainted Anneal result.**

## Interpretation

* The broker caches only candidate subscription identities, by account and literal subject. Membership changes invalidate the account, and reload clears the cache. Echo, authorization, subscription budgets and queue selection run on every delivery. The limits are 1,024 entries and 1 MiB of estimated data, not allocator RSS. Go uses different local caches and implicit subscriptions; neither hit rates nor absolute subscription totals are identical by design. Configuration switches `disable_sublist_cache` and `no_sublist_cache` disable caching without disabling matching.
* Account CONNZ and STATZ queries received through the implicit service imports use authenticated account scope. Account parameters in request bodies cannot broaden that scope. Only static, non-expiring validated account graphs are supported, not operators/JWT resolution. Route/leaf/gateway counters count admitted frames, not end-to-end acknowledgments.
* On Linux CPU and RSS use procfs and the system tick/page sizes; the CPU interval is demand-driven. The first RTT estimate measures connect setup, later samples follow server-initiated PING/PONG. SendQ represents native per-client delivery channels, not all internal Go queues.
* The Rust file store fsyncs and atomically renames its image, then syncs the directory. It reports its own sync_always, actual path and unset memory/storage limits, **not** the Go interval or Go-computed resource quotas. Both /jsz and /varz therefore still differ. No fabricated GOMAXPROCS, release commit, unsupported feature flags, stalled-client or Go disk-wait counters.
* Monitoring HTTP has **no authentication**. Keep its listener on loopback or a separately secured private network. Opt-in config and auth queries can expose operational metadata. No raw credentials are included in these test artifacts.

## Reproduce

Use the [pinned oracle setup](../../parity/README.md). Run from the repository root; set NATS_GO_ORACLE to an absolute path. Use fresh output paths. Expected nonzero exits for field shapes, baseline, and top-level config indicate unresolved differences and must not be converted to passes.

```sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo build --locked
cargo test --locked --workspace
cargo test --locked -p nats-rust-routes --test mixed -- --ignored
BIN="$PWD/target/debug/nats-server"
python3 -B parity/monitor_behavior.py --go "$NATS_GO_ORACLE" --rust "$BIN" --report target/behavior.json
python3 -B parity/monitor_shape.py --go "$NATS_GO_ORACLE" --rust "$BIN" --report target/shape.json --markdown target/shape.md
python3 -B parity/matrix.py --go "$NATS_GO_ORACLE" --rust "$BIN" --out target/matrix
python3 -B parity/option_surface.py --go "$NATS_GO_ORACLE" --rust "$BIN" --report target/options.json
python3 -B parity/replay.py --go "$NATS_GO_ORACLE" --rust "$BIN" --seeds 13 71 2026 42 7 1701 65537 113 --steps 500 --traces target/traces --report target/replay.json
python3 -B parity/verify_replay.py target/replay.json target/traces
```

For the rest of the smoke commands see [the prior test record](../TESTS.md). Its results remain historical and tied to its own binary, not this increment.
