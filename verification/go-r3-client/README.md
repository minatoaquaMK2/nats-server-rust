# Cold resume with the official Go client

Run on an isolated, unprivileged Linux host with Python 3.11+, a Go 1.27.5 toolchain, and a prefilled Go module cache. Use a clean extraction of the reference server at `0045630c9d65e23d6173642b071d4c5d78d0de87` (v2.15.4) as `GO_SRC`. The driver checks that revision's go.mod and go.sum and obtains `github.com/nats-io/nats.go v1.55.0` from the offline cache with `-mod=readonly`. It checks the built SDK version with `go version -m`.

From the Rust project root run

```sh
client="$PWD/verification/go-r3-client"
(cd "$GO_SRC" && GOPROXY=off GOWORK=off go test -mod=readonly -count=1 -v \
  "$client/positions.go" "$client/positions_test.go")
cargo build --locked --offline --release --bin nats-server
out=$(mktemp -d)
python3 -B "$client/run.py" "$GO_SRC" "$out/results" \
  --rust "${CARGO_TARGET_DIR:-$PWD/target}/release/nats-server"
```

The first command checks only that the planned positions advance independently across the two phases. It does not link the SDK. The driver builds the client first. It creates two private temporary groups in sequence using only ordinary `nats-server -c server.conf`. Each group has three loopback processes and three distinct stores under one home. All data is synthetic.

1. Create file stream ORDERS and two R3 explicit-ACK pull durables, WORK and AUDIT. Publish five fixed messages, checking each PubAck. Bind both names with `nats.Bind`.
2. Use one `Fetch(1)` and one `AckSync()` at a time. Check the content, SDK-parsed identity, both sequence numbers and first delivery. Check both consumers after every confirmation. WORK reaches 2, AUDIT reaches 1.
3. Close the client and stop all three processes cleanly. Restart with the same directories and configs. A new client only binds existing names. Check the exact stream and consumer creation times, both positions and backlogs before taking another message. AUDIT receives 2 and WORK receives 3.

All requests use ordinary client methods. No raw protocol, manual ACK subject, broker patch, score change, failover or external services are involved. A cold restart is an orderly stop, not an abrupt loss. The 12-second election wait is a bound for this test environment. A failed observation terminates the comparison. A missing prerequisite exits with code 2 and records BLOCKED. Both per-server results and their raw client traces are required for a pass.
