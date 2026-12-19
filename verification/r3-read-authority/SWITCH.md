# Live partition on the isolated R3 switch

The ordinary loopback SDK experiment and this optional link experiment cover
different faults. This one reuses the [private fixed membership
lab](../../distribution/clustered/multihost/README.md). It requires exactly
one Linux controller and three disposable Linux guests on a private virtual
switch. Each voter has a different kernel boot ID, address, UID, temporary
directory and local test disk. The controller can still reach each client
port while the switch disconnects one voter from the other two. No host
network setting, proxy, packet rewriting or process suspension is involved.
A single physical machine can host all four guests.

## Inputs

Use the existing switch fixture with the three serial worker channels on
the controller. The helper `partition.links` uses that fixture's private
control file. Start with a fresh lab. All four images need Python 3.11+
and the existing fixture prerequisites, including OpenSSL, procfs and
iproute2. Use the controller's unprivileged runner and nats-py 2.17.0.
Supply the following immutable inputs to the fixture.

* Build `nats-server` using Rust 1.88.0 and `cargo build --locked --offline
  --release --bin nats-server`. Build `nats-r3-local` on the same architecture
  with `cargo build --locked --offline --manifest-path experiments/openraft/Cargo.toml
  --features r3-cli --bin nats-r3-local`. Only the test controller uses the
  latter to provision temporary identities.
* Use the [official Go v2.15.4 Linux ARM64 release](https://github.com/nats-io/nats-server/releases/tag/v2.15.4).
  Its archive SHA-256 is `8ce448e40add804c5ed7be3fffe6d0e821d62afe4206c3241dad5c1266434d93`.
  The unmodified executable SHA-256 is `abd2b2b1086993e1e36dfa50a666745603c99e5911e89fe834b8b451d4b047b2`.
  The same-host experiment separately builds the pinned Go source.
* Supply the same Go and Rust binaries to each worker as `go` and `candidate`.
  The driver checks worker and binary hashes. The fixed Rust group uses
  explicit private enrollment, with no changes to ordinary automatic startup.
  Every broker runs with `-c`, a fresh file store and the lab's existing TLS
  and authorization configuration. There is one R3 stream and one R3 durable.

Run from the repository root in the controller. Use a new directory.

```sh
dir=$(mktemp -d)
s=verification/r3-read-authority
bash "$s/check_switch.sh" /share/candidate /share/go-arm /share/keygen "$dir/lan" 3
python3 -B "$s/test_switch.py" "$dir/lan"
```

The last command also runs offline on the receipts. The driver invokes
`controller()` to check the three devices, test route and user. The script
returns 77 outside the disposable controller. Keep the raw logs for every
attempt, including any failed placement, election, confirmation or recovery.

## Observation points

Each repetition uses four new clusters. For each binary, select the actual
leader once by StreamInfo and once by ConsumerInfo. Go can choose different
leaders. Bootstrapping uses the existing readiness checks. After selection
every INFO is a single SDK call. Record request count, monotonic interval,
reply, original TLS socket and authenticated endpoint. The scorer correlates
each one with the original SDK request and corresponding reply.

1. Confirm five messages and zero deliveries on all endpoints. Leave every
   process running. Disconnect the selected node in both directions from
   each other voter, keeping the other pair and the client links intact.
2. Read both APIs on the isolated node after 0.1 and 5.1 seconds. At 10.5
   seconds or later ask the surviving pair for current leaders once. Require
   both leaders on that side. Publish number 6, fetch number 1 and confirm
   it with AckSync there. Retain the PubAck and synchronous ACK receipts.
3. Only after both confirmations, issue the next pair of reads on the old
   node. Verify progress on the majority, then sample the isolated node at
   16.1 and 24.1 seconds or later. A Go projection of the earlier image
   is recorded separately by API, reported leader and committed position.
   For Rust every solitary query must yield 503/10008. A timeout is distinct.
4. Restore the switch in a finally block. Check both directions' drop
   counters, zero deliberate drops on every unaffected link, all PIDs and
   boot IDs, TLS continuity and zero reconnects. At 18 seconds after healing,
   require all endpoints to report sequence 6, ACK floor 1 and five pending.
   Compare the Rust committed log identities on disk before, during and
   after the cut, and require the former leader to catch up.

All timings describe sample placement. They are not deadlines guaranteed by
either broker. This experiment covers a clean bidirectional split and heal.
It does not measure independent host failures, arbitrary delays, loss of all
client paths or general linearizability of JetStream.

## Compare the observed history to TLC

Copy the two verified output directories to the same machine and run
`python3 -B verification/r3-read-authority/history.py "$formal" "$lan"`.
Use a completed `formal.py` run including controls and the `lan` directory
from the switch test. Only reads of the selected group enter this comparison.
The projected order is `Split → Elect → Write → Admit`. The new majority
is observed via the SDK, and both writes have completed before the new
invocation starts. Every interval ends before healing. No clocks are compared
between machines. The program checks the entire reachable clean-model
suffix before the next heal, and the separate `stale-flag` counterexample.

A response containing the previous state with the original leader label
is an observable witness to the invalidity of treating that label as read
authority. A leaderless projection is counted separately. The comparison
is inconclusive for that witness if no such labelled result occurs for an
API. Report the original data even then. A matching event order does not
identify every internal Go action. This is a counterexample to a proposed
client contract, not a claim that Go promised the stronger rule.
