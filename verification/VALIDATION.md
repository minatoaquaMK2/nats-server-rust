# Repeatable validation

Run fresh test programs from repository root. Use a new --out directory on
each run. All broker traffic is synthetic and on loopback; do not use a
deployed broker or an existing store. No prior acceptance JSON is a test input.

## Start here

    python3 -B verification/check.py --out target/validate-quick

Quick needs Python 3.10+ and the [server toolchain](../README.md#try-it-locally). It runs the
runner and original parity harness policies, Cargo workspace tests and
live Core/CLI/standalone JetStream smoke. There is no Go or client package
dependency for quick. Use --offline for a populated Cargo cache, and
--target-dir to reuse builds. Cargo's separate ignored mixed-Go tests are
not quick coverage. With --rust, live tests use a frozen existing binary;
selected Cargo tests still apply to the checkout.

    python3 -B verification/check.py --rust target/debug/nats-server \
      --only wire-core --only wire-cli --only wire-jetstream \
      --out target/validate-smoke

Use --list to see gate IDs. --only must name a gate in the selected tracks,
or in quick if --track is omitted.

## Minimum Rust version

On Linux, run the [build check](test_msrv.sh) with Rust and Cargo 1.88.0
on `PATH`. With rustup and that toolchain installed, run

    rustup run 1.88.0 ./verification/test_msrv.sh

It checks the root package's declared minimum and default cluster feature,
then builds the standalone and default release binaries with `--locked`.
The final binary uses the default features. Set `CARGO_NET_OFFLINE=true`
to use a populated cache.

## Opt-in profiles

Use the [pinned Go setup](../parity/README.md) and point GO_NATS at the
official v2.15.4 Linux x86-64 binary. The runner rejects a different digest
and never downloads an oracle. Client and archive profiles use the
unmodified nats-py 2.17.0 package in your chosen Python environment; they
do not install it automatically.

    python3 -B verification/check.py --track differential \
      --go "$GO_NATS" --rust target/debug/nats-server --out target/validate-go
    python3 -B verification/check.py --track clients \
      --go "$GO_NATS" --rust target/debug/nats-server --out target/validate-clients
    python3 -B verification/check.py --track archive --track repeat \
      --go "$GO_NATS" --rust target/debug/nats-server --out target/validate-recovery
    python3 -B verification/check.py --track fault \
      --go "$GO_NATS" --rust target/debug/nats-server --out target/validate-deadline

| Track | Fresh behavior exercised |
|---|---|
| differential | The fixed 83 baseline and separate 54 extension cases, covering Core, CLI/config, accounts/monitoring, transports, ordinary route links, and standalone JetStream. Raw Go-store refusal and exact pull-byte wire frames are additional separate checks. |
| clients | Consumer PAUSE, API level, BackOff, pull inactivity lifecycle, DeliverByStartTime, AckAll, pull byte budgets and caps, ReplayOriginal and independent Core responsiveness, initial last-per-subject, Direct Get sequence, timestamp, and MultiLast snapshot pages, live route retry logging with reload, leaf/gateway startup error cadence, and [legacy default JetStream domain routing](default-js-domain/README.md) via an ordinary leaf tree. |
| archive | Native public SNAPSHOT/RESTORE, supported portable Go↔Rust archive with a durable consumer, and PAUSE, BackOff (native and positive-schedule portable), DeliverByStartTime and ReplayOriginal (native, portable, and running restore) recovery. No raw files are opened by the opposite engine. |
| repeat | Direct Get timestamp and ReplayOriginal precision; three fresh rounds by default. --rounds 1 through 5 can be chosen for client/archive/repeat probes. No retry hides a failing round. |
| fault | Ordinary write-deadline close/retry witness on disposable loopback servers. Failure to induce the deadline on the pinned Go reference is an oracle error, not evidence for Rust. |

The summary records requested tracks, executable snapshots and hashes,
versions, source revision and gate/case results. Its top counts are gates,
not individual cases. Unselected gates are skipped explicitly. Exit 1 is
a behavior regression; exit 2 is a missing input, invalid reference or
runner/report error. Exit 0 is either PASS for the selected narrow checks or
PASS_WITH_EXPECTED_GAPS for the regression baseline. Neither assures 1:1.

## Exact expected gaps, not parity passes

The default Linux broker must match the pinned reference on
`replicas.failover`. Use a disposable home for differential runs to isolate
the persistent three-voter catalog. The [config-only process suite](../distribution/clustered/README.md#reproduce-the-ordinary-tests)
also checks a surviving follower connection and pre-network replay.

The four baseline exceptions are interop.reads_go_store,
interop.writes_go_store, interop.reads_go_durable and interop.writes_go_durable.
Each must have the existing incompatibility diagnostic
after its Go control passed. A timeout, oracle failure, changed failure mode,
new difference, or unexpected success fails the regression monitor. The
original differential runner still returns nonzero for these four mismatches.
Standalone foreign-store refusal is a separate safety check, not a pass for
raw store or durable ACK interoperability.

The [specialized entrypoints](specialized/README.md) run the real-client
subject probe, Go-only consumer leader control, the [scoped R3 graceful
failover comparison](specialized/replica-failover/README.md), detached
OpenRaft and managed mixed INFO test code; their results stay separate. The
[external input manifest](external-tracks.json) keeps experimental raw
FileStore, mixed Go Raft, OpenRaft, and Mac-only Anneal distinct.
--bundle TRACK FILE SHA256 records an exact external input as verified,
**not run**. Bundles are not unpacked or executed. This runner never
invokes Anneal; use the [separate proof workflow](PROOFS.md).
