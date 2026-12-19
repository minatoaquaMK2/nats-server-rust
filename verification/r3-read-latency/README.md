# R3 metadata reads after a leader transfer

An enrolled fixed three-voter broker runs one fresh leader ReadIndex per
Stream INFO or Consumer INFO. The reply and its applied position come from the
same locked image. The leader checks membership and term, and a forwarding
voter checks the leader again on receipt. A peer's optional applied position
can save a separate status RPC only for a request issued after this read began,
on the same live route and through the returned image. A missing or insufficient
position requires the usual Applied query. This evidence cannot authorize
the read, a write or a transfer.

New INFO calls leave the log and replicated clock alone. Old INFO entries retain
their effect during replay. With clock skew, an INFO timestamp from a fast leader
does not advance the deduplication clock on a slower successor. Message GET,
publishes, pulls, ACKs and configuration changes still use the log. The Linux
enrollment build enables the existing Ed25519 library's standard `fast` feature
for signed traffic. The algorithm, keys and per-frame checks stay the same.
Use matching brokers on all voters. This protocol has no mixed-version fallback.

## Reproduce

See [first-read profiling](PROFILING.md) for the separate diagnostic build,
optional Linux eBPF capture and balanced comparison of two release binaries.

Use a disposable Linux system with procfs, loopback, a non-root account, Python
3.11+, nats-py 2.17.0, Rust 1.88.0 and the locked Cargo caches. Follow the
[leader-transfer prerequisites](../r3-leader-transfer/README.md) for Go 1.27.5,
pristine Go server v2.15.4 at `0045630c9d65e23d6173642b071d4c5d78d0de87`,
nats.go v1.55.0, Java 25 and TLC 2.19. Set `GO_SRC` and `TLA2TOOLS` to absolute
paths. Both runners build offline. No production stores or running brokers are
needed. Run serially at the root.

```sh
out=$(mktemp -d)
export CARGO_TARGET_DIR="$out/target"
suite=verification/r3-read-latency
bash "$suite/run.sh" "$GO_SRC" "$out/acceptance"
bash "$suite/diagnose.sh" "$PWD" "$GO_SRC" "$out/diagnostic" read-index
```

The primary gate runs the original six Go/Rust pairs with a clean release build
and the unchanged overlap and shutdown checks. It repeats the original scoring,
checks the same surviving connection and rejects any read error or extra
election sample. A separate nats-py check compares inode, modification time,
digest and committed log ID on three fresh stores after 36 reads. It requires
exactly one additional entry after one publish and nine more reads. Both serial
and concurrent runs require three 503/10008 responses after both peers stop.
Only the setup helper waits for a new cluster to enroll and apply the fixture.

To reproduce the former cost, extract the verified baseline into a new
directory and pass that directory to the current diagnostic script.

```sh
mkdir "$out/prior"
git archive 35db83c017c82690a5bb4f790cafa8336edc046d | tar xf - -C "$out/prior"
bash "$suite/diagnose.sh" "$out/prior" "$GO_SRC" "$out/old" logged
```

A diagnostic run patches only disposable copies and saves the diff. Its two
pairs are excluded from the primary six. Each SDK call retains its original
deadline and request count. Probes perturb scheduling. Compare stages and
counts before inferring changes from small timing differences.

## Read the numbers

* `acceptance/six.json` records the original exit-to-observation interval. It
  starts when the old process exits. It includes two checks of TCP socket
  ownership, the controller release, three serial SDK calls and the receipt.
  The earlier SIGTERM-to-exit duration is reported separately in
  `acceptance/primary/live/results.json`. The middle window
  `release_to_sdk_ns` also includes interprocess signaling and client checks.
* `diagnostic/timing.json` and `old/timing.json` include the exact duration of
  StreamInfo, ConsumerInfo(WORK) and ConsumerInfo(AUDIT). For Rust the
  `parts_ns` fields add up to the SDK call. Routing includes dispatch and
  endpoint work. Each `rpc` is nested in those timings. Its outbound and
  inbound legs include authenticated framing, queueing, transport and wakeup.
  The handler of a forwarded read includes its own majority check.
* `nested_ns` includes control envelope work and the union of overlapping
  persistence spans. Neither belongs in a second sum. Persist includes encoding
  and durable file replacement. It is not an fsync count. Incomplete periodic
  heartbeats are retained separately. All processes use the same kernel clock.
  The script records the small correction between monotonic and UTC clocks.
* Treat missing samples, error replies and changed connections as failures.
  These tiny runs establish a bounded comparison on this host. They cannot
  provide tail percentiles or independent-machine latency guarantees.

## Logical and model checks

```sh
python3 -B "$suite/test_timings.py" -v
python3 -B "$suite/test_profile.py" -v
python3 -B "$suite/test_incomplete.py" -v
python3 -Bu "$suite/test_logic.py" --out "$out/mutations"
python3 -Bu "$suite/check.py" --out "$out/model"
python3 -B "$suite/test_graph.py" "$out/model"
```

The [project skill](../../.agents/skills/r3-read-latency/SKILL.md) maps the
compiled Rust decisions to the model. A clean graph has 486 states and 841
distinct labelled transitions, including terminal loops. The checker compares
each state and successor with an independent enumeration. Ten isolated Rust
mutations must fail the named invariants, replay in Rust, then restore the exact
clean graph. The native tests additionally distinguish actual application from
replication, exclude mutations from the query path, and check concurrent
application, checkpoints, deletion, ACK holes and the deduplication boundary.
TLC assumes a correct fresh OpenRaft barrier and authenticated routes. It checks
the bounded decision logic, without modeling time costs, all of Raft or the
operating system.
