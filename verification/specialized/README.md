# Opt-in tests for integration and experimental paths

These are test **programs**, not saved result assertions. Use Linux with Python 3.11+ and `nats-py==2.17.0`. Nothing is downloaded or installed by the runner. Each selected scenario uses only disposable localhost processes/stores; never point it at a real broker or data directory. Provide a new output directory per run. Exit 0 is a completed pass for that profile only; 1 is a failure; 2 with a summary is blocked on missing inputs. CLI argument errors also return 2.

From the repo root, with the official pinned v2.15.4 Go Linux x86-64 binary:

```sh
python3 verification/specialized/run.py subject-client --go "$GO_NATS" --rust target/debug/nats-server --repeat 3 --report-dir ./subject-report
python3 verification/specialized/run.py go-consumer-control --go "$GO_NATS" --repeat 3 --report-dir ./go-consumer-report
```

The subject case uses the released client and a subscription readiness barrier; it distinguishes one-token from tail wildcards and asserts delivered payloads. The Go consumer case checks actual leader replacement and stale-peer rejoin and records the committed and pending consumer positions. The latter is a **Go reference**, not a Go/Rust mixed result.

For an explicitly built Rust-only OpenRaft lab (v0.10.2, separate Rust toolchain and feature; not the default broker), provide its server and key generator separately:

```sh
python3 verification/specialized/run.py openraft-r3 --openraft "$OPENRAFT_SERVER" --keygen "$KEYGEN" --report-dir ./r3-report
python3 verification/specialized/run.py openraft-lifetime --openraft "$OPENRAFT_SERVER" --keygen "$KEYGEN" --report-dir ./lifetime-report
```

The scripts are the frozen real-broker source tests from checkpoint `0606eeb2` (source/evidence archive SHA-256 `e27373dbfce339224fd3469ac3933b14f755d8ca5013ff7af1557b1360c8be93`). They use disposable, test-only identities; production credentials are not inputs. They record the actual binary identities instead of conflating a rebuild with the historical executable. These Python tests do not enable the experiment, promote it to default, or cover the unverified post-reset application-WAL change.

The graceful R3 comparison is a separate test. Use the normal Rust binary,
the explicitly enabled historical OpenRaft broker and its key generator,
plus the stock Go binary:

```sh
python3 -B -O verification/specialized/run.py replica-failover-compare \
  --go "$GO_NATS" --rust target/debug/nats-server \
  --openraft "$OPENRAFT_SERVER" --keygen "$KEYGEN" --repeat 3 --report-dir ./r3-compare
```

The same released client creates a file-backed R3 stream, gets a PubAck,
stops the actual first leader with SIGTERM, reads the committed binary
payload and headers, and obtains the next sequence from the new leader
without retrying publishes. For Go, normal route config and public Stream
INFO establish the leader and current replicas. For the OpenRaft experiment,
the fixture's pinned members, persisted committed votes and applied Engine
copies are a separate witness; plain public Stream INFO on this checkpoint
does not expose equivalent leader or follower metadata. Ordinary Rust uses
the unmodified stock topology shape and must show the specific known startup
refusal on all three nodes, not an arbitrary process failure. A passed
comparison therefore does **not** change the default `replicas.failover`
classification, certify mixed Go/Rust peers, or imply the same public
topology response. See [the comparison record](replica-failover/README.md).

Some tests also require test-only implementation sources that do not belong in the default server:
- **Real managed mixed stream INFO:** the experimental source archive SHA-256 `ca03796688f7ab646b49b945c5a2e4860a34bdc7a89cf9c6747ab34c7bcdc6ad` includes `replay-managed-info.sh`, its official Go overlay test, and a separate native actor. Run that script only against a complete pinned Go checkout `0045630c9d65e23d6173642b071d4c5d78d0de87`, Go 1.27.5 and preinstalled dependencies in a disposable environment. No default mixed deployment.
- **Managed mixed CONSUMER.INFO:** not a passed tier. The local preview in source archive SHA-256 `55a722208105b0b326d9c1d1af321212798ea70a4cb534b4d81e8f800b0d6bc4` has its own Cargo tests and preview CLI fixture. No real Rust consumer leader or public mixed API was run.
- **Anneal:** see `../subject/verify.py` and `../PROOFS.md` for the separate source-only verification and receipt acceptance workflow. The actual proof execution belongs on the Mac mini in a supported isolated Linux guest. The test runner above neither invokes Anneal nor treats client tests or a contained-alpha receipt as a successful production proof.

The mixed stream runner can replay that exact external fixture without automatic network downloads and produces a structured blocked/failed/pass result:

```sh
python3 verification/specialized/run_managed_stream.py --fixture-archive "$STREAM_INFO_ARCHIVE" --upstream "$PINNED_GO_CHECKOUT" --report-dir ./stream-info-report
```

The authoring environment can run the Go stock control; the historical mixed receipt is separate. Missing Go build inputs should yield blocked, not passed.
