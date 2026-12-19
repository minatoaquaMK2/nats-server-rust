# Stream leader change with two durable pull consumers

This Linux integration test keeps one nats.go v1.55.0 connection and two bound subscriptions on a surviving server. It compares ordinary three-voter Go v2.15.4 and Rust groups created in separate temporary directories. No other servers, client seeds, SDK reconnects or background services are needed.

## Run

Use a disposable Linux host as a non-root user with Python 3.11+, Bash, Rust 1.88.0, Go 1.27.5, and the locked build caches. Keep `TMPDIR` on a private local filesystem. Local procfs must expose the test user's process descriptors and TCP table. A missing platform prerequisite is blocked. Use a fresh output path **outside** both source directories.

Set `GO_SRC` to the clean source extraction at `0045630c9d65e23d6173642b071d4c5d78d0de87`. The preflight reuses the original cold test's source, module and SDK checks. The default build is offline. With an empty Go module cache, append `--download` to the check command to allow the public module proxy for preparation. The live test only contacts loopback.

```sh
export GOTOOLCHAIN=local
suite="$PWD/verification/go-r3-failover"
work=$(mktemp -d)
export CARGO_TARGET_DIR="$work/target"
cargo build --locked --offline --release --bin nats-server
bash "$suite/check.sh" "$GO_SRC" "$work/evidence" "$CARGO_TARGET_DIR/release/nats-server" --rounds 3
```

`check.sh` runs the Go unit tests and vet, collects paired traces sequentially, rescores the raw events, then runs offline controls. An error stops the run and preserves the logs. `COLLECTED` alone only indicates that the driver finished. Keep `status.json`, the complete per-side directories and the preflight logs. To recheck the evidence without running either server, use

```sh
python3 -B "$suite/receipts.py" "$work/evidence"
python3 -B "$suite/controls.py" "$work/evidence"
```

## What the test checks

1. Start A, B and C with `nats-server -c server.conf` using the unchanged cold test configuration generator. Each has its own store. A setup client creates ORDERS with five messages and two explicit-ACK R3 pull durables. Check every PubAck and record creation times.
2. Read the current stream leader from `StreamInfo`. Pick one of the other two members, alternating the follower index across rounds. Bind WORK and AUDIT once on a connection with `NoReconnect`. Fetch and confirm WORK 1, AUDIT 1, WORK 2. Check both positions and backlogs after every `AckSync`.
3. The local driver sends SIGTERM to that stream leader and waits for a clean exit. Only then does it release the client. Require a new stream leader, a live majority in each of the three SDK views and unchanged positions. The same handles fetch and confirm AUDIT 2 and WORK 3 while the old process is still down.
4. Start the stopped server normally with its original config, path and store. Require all three voters current. Read both positions through a separate observer on the returned server and check again on the retained connection. All five deliveries must have the expected subject, content, consumer, sequence, pending count and delivery count of one.
5. Once the session has finished, stop all three and restart on the original stores. A new read-only SDK observer checks identities, ACK floors 3 and 2, pending counts 2 and 3 and no outstanding ACKs. This extra cold check is scored separately from connection continuity. On Rust, startup replay must show 2 and 1 on the returning voter and 3 and 2 on all three cold starts. Go startup logs report the restored message and consumer counts. Go per-consumer positions come from the SDK.

The handshake between the Go client and Python uses local pipes. Only SDK methods communicate with servers. Six synchronization points plus a sample while the old process is down tie SDK connection IDs and address pairs to the same established client and broker socket inodes, file descriptors and PIDs. The Rust profile does not admit the HTTP monitor, so no monitor port or product changes are needed.

Every completed information read must agree with the expected state. A failed later read cannot hide an earlier successful result. Only information queries at election, rejoin and recovery can be resampled after a transient read error. Each request has at most three seconds within a shared 35-second observation budget. The SDK can report a timeout as a context deadline. Every error and converging view is retained. No application retry is allowed for creation, publication, binding, fetch or ACK. Elapsed times include sampling and client work. A match on state and connection continuity makes no claim of uninterrupted read availability.

The Go reference can have different leaders for the stream and each consumer. The Rust profile shares one fixed group. This exercise covers graceful leader loss on one host. It does not exercise reconnection, minority service, independent failure domains, abrupt process loss or cross-format disk handoff. Negative controls alter copies of evidence in memory only.
