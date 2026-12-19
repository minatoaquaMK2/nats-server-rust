# Profile the first three metadata reads

Use the [Linux lab prerequisites](README.md#reproduce). Run only with dedicated
test data, a non-root account, no network beyond loopback and a trusted checkout.
The official six-pair test in `run.sh` remains the release measurement. The
original first view must succeed on the original socket. Keep errors, additional
observations and failed runs. Neither the profiler nor a later sample can
replace a failed release measurement.

## Diagnostic capture

Use an absolute `GO_SRC` for the pinned Go source. The build needs cached
dependencies, `nm` and a simple absolute output path with no spaces. The
checkout, server, client and diagnostic copy have distinct roles. The two
servers under comparison receive fresh synthetic stores on each run.

```sh
suite=verification/r3-read-latency
out=$(mktemp -d)
bash "$suite/profile.sh" build "$PWD" "$out/build"
```

This creates an external, instrumented copy of the broker and test client.
Review `trace.diff`, the signed traffic path, `symbol` and `bin.sha256`.
No broker feature, command line flag, credential, network interface or
additional SDK request is needed. The diagnostic clock records numeric
identifiers, frame sizes, sender and receiver costs. Ordinary lab logs also
contain fixture metadata. Keep them private.

For a process-only capture, continue to the run command. For a second clock,
in a separate terminal in the same disposable Linux VM use an authorized
observer with bpftrace and support for uprobes. Review the generated probe
file before tracing. Use the same absolute `out` directory in both terminals.
The observer needs tracing privileges. The brokers and SDK must still run
under the unprivileged user who built the binary.

```sh
rc=0
bpftrace -B line "$out/build/observer.bt" >"$out/events" 2>"$out/observer.err" || rc=$?
printf '%s\n' "$rc" >"$out/observer.exit"
```

Wait for `R3BPF READY` in the events file. The [bpftrace 0.23 uprobe](https://bpftrace.org/docs/release_023/language)
targets one explicit diagnostic executable and account. It reads only
three integer arguments to `nats_r3_diagnostic_span`. They identify the
stage, ticket and edge. Process ID and monotonic time come from the kernel.
An async task can resume on a different thread. The join uses PID, ticket and
stage. A per-process random ticket offset helps distinguish PID reuse.

Run the original single-connection scenario in the first terminal. The default
two pairs alternate the initial follower choice. Classify the actual paths
using the receipts.

```sh
bash "$suite/profile.sh" run "$GO_SRC" "$out/build" "$out/results" 2
```

After the run returns, interrupt **only the observer** with Ctrl-C and wait for
`R3BPF DONE`. Require a successful observer exit and empty stderr. If tracing
is unavailable, retain the process-only output and report the eBPF check as
blocked. Avoid changing kernel protection settings.

```sh
test "$(cat "$out/observer.exit")" = 0 &&
    bash "$suite/profile.sh" join "$out/results" "$out/events" "$out/observer.err"
```

Use one fresh results directory and one observer log per capture. The CLI
preserves receipts on failure. A baseline checkout with the same ReadIndex
and control layout can replace `"$PWD"` in `build`. Every insertion anchor
must match once. Review the source again if the adapter refuses a new layout.

## Reading the numbers

`profile.json` and `ebpf.json` show nanoseconds. The SDK window starts when
the controller releases the original client after the old leader exits. It
ends at the client's first elected-view event. It includes signaling, API calls
and client checks. `timing.json` also records the observer's socket checks
outside that window. The SDK issues StreamInfo, ConsumerInfo for WORK, then
ConsumerInfo for AUDIT in sequence.

* `elapsed_ns` in a pair's totals partitions that SDK window. `read_index`
  includes the fresh OpenRaft quorum check and wait for the read boundary.
  `forward_excluding_handler` subtracts the entire remote handler from the
  caller's forwarding interval. The rest includes image capture, broker,
  SDK and coordination. Direct reads have no forwarding cost.
* Each call also records inclusive forwarding. It contains the leader's
  ReadIndex. Never add these two inclusive measurements.
* Request and response legs show separate preparation, seal, transit, open
  and delivery intervals. Transit runs from the end of seal to the start
  of open. It includes the writer queue, scheduling, TCP and frame parsing.
  It cannot isolate network delay.
* `nested_ns` records signing, verification and both message digests inside
  those legs. Their work overlaps the intervals above. `nested_bpf_ns` uses
  the observer clock. It includes probe entry and exit overhead. A frame
  must agree in direction, RPC number, serial, byte length and event order.
  Every selected span must have a matching observer record in join mode.
* The attribution assumes the original two live voters during the first
  view, a shared kernel clock, and a single complete heartbeat RPC nested in
  each ReadIndex. Ambiguous, incomplete or resampled observations fail.
  Unrelated heartbeats and monitor calls remain in the timing receipts.
  Instrumentation overhead and scheduling differ across runs. Never subtract
  numbers from different captures to infer an unmeasured component.

## Inspect a rejected Go first view

If the Go oracle fails its first observation, the paired measurement remains
incomplete. Stop the observer as usual and keep its original exit code and
both logs. Do not start another observation to replace the missing view.

When the results include a failed `timing.json`, use this offline reader to
inspect the complete Rust observations. It never starts an SDK or a broker.
Choose a new output file outside the results directory. For process-only
data omit all three observer arguments.

```sh
python3 -B "$suite/incomplete.py" "$out/results" --save "$out/incomplete.json" \
    --bpf "$out/events" --stderr "$out/observer.err" --observer-exit "$out/observer.exit"
```

The reader repeats the strict scorer on the saved receipts and requires the
same rejection and timing values. Every rejection must be a Go first-view
read error. All Rust observations must pass the original checks. A valid
diagnostic has status `INCOMPLETE` and returns **1**. It has no paired timings
or Go latency estimate. Invalid inputs return **2** without a new report.
Run `python3 -B "$suite/test_incomplete.py" -v` for the refusal tests.

## Compare two releases

For a separate regression experiment, use two ordinary release builds from
known source trees compiled with the same toolchain and settings. The
crossover uses the pinned Go source for the SDK build. It compares the two
Rust executables. For Go versus Rust run the original six-pair test.

```sh
python3 -Bu "$suite/crossover.py" "$GO_SRC" "$OLD_SERVER" "$NEW_SERVER" "$out/ab" --blocks 3
python3 -B "$suite/test_profile.py" -v
```

Each block contains four fresh pairs. Both builds run first and second for
each follower choice. Every server runs through the same leader change,
ACKs, rejoin and cold verification. A different direct/forwarded role within
a pair, an unbalanced sample, a lost connection, an extra first read or a
changed binary invalidates the comparison. Compare `summary.json` with
`pairs.json` and the raw receipts. A negative paired delta means the
candidate was faster. Inspect both roles and both orders before drawing a
conclusion. There is no machine-independent millisecond threshold.
