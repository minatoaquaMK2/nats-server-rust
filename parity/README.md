# NATS Server differential checks

This directory compares two independent **processes**, not two in-process APIs. The reference is the [official v2.15.4 Linux amd64 release](https://github.com/nats-io/nats-server/releases/tag/v2.15.4), pinned to the annotated tag and [source commit](https://github.com/nats-io/nats-server/tree/0045630c9d65e23d6173642b071d4c5d78d0de87). No Go installation, external client package, running broker, production credentials or existing store is needed.

## Run

Linux x86-64, Python 3.10+, OpenSSL CLI with SAN support, and a local build of the candidate. Run from this directory. The fetch step is the only required download. Both the original archive and the extracted executable have pinned SHA-256 values in fetch_oracle.py. An existing unverified executable is rejected, not overwritten.

    python3 -B -O -m unittest -v test_harness
    python3 fetch_oracle.py
    python3 parity.py --list
    python3 parity.py --oracle-only --suite all --report report-oracle.json
    python3 parity.py --rust ../target/debug/nats-server --suite all --report report-full.json

For offline installation, use the official release archive:

    python3 fetch_oracle.py --archive /path/to/nats-server-v2.15.4-linux-amd64.tar.gz

For a particular regression, use a comma-separated list of suite names or exact case IDs. If the binary lives elsewhere, pass its actual path.

    python3 parity.py --rust ../target/debug/nats-server --suite core.connect_null_options,core.header_downgrade
    python3 parity.py --rust ../target/debug/nats-server --suite cli,config,auth,accounts,monitor
    python3 parity.py --rust ../target/debug/nats-server --suite js,storage,interop
    python3 parity.py --rust ../target/debug/nats-server --suite transport,mqtt,topology,mixed,replicas

## What the result means

- MATCH means both processes executed the named probe, met its assertions and produced the same normalized projection. It is not a claim of full feature equivalence.
- DIFFERENT means both returned evidence but selected values differ. CANDIDATE_ERROR means the candidate did not fulfill the fixture, including refused startup, timeouts or assertion mismatches. A guard rejecting an unsupported store is still not interoperability.
- ORACLE_ERROR is an invalid baseline, not a Rust pass. ORACLE_OK is emitted only in explicit reference-only mode and never counts as a differential pass. Unknown selectors, absent executables, the wrong oracle, and comparing the official binary to itself are errors.
- Exit status: 0 if all selected differential probes matched (or all explicit oracle-only probes succeeded); 1 on a candidate discrepancy; 2 on an invalid reference, incorrect arguments, or an oracle failure. A failing comparison still writes its JSON report.
- Reports identify the binary snapshot, pinned source, tool revision by content hash, per-suite counts, and per-case evidence. Rebuilding in another terminal does not change the copied candidate mid-run. Binary payloads use base64 objects. Timings are diagnostics, not benchmarks.
- Generated IDs, ports, timestamps, certificate material, queue-member selection and the particular elected leader are not compared literally. The probes instead check relevant invariants: matching client and monitoring IDs, full delivery multisets, a changed leader, committed values and ACK metadata. CLI version checks compare the version banner shape, not its exact build identifier. Monitor fixtures deliberately select documented fields rather than requiring identical Go runtime statistics.

All live fixtures use disposable directories and loopback addresses. TLS uses a one-off certificate trusted by the local test client. All cross-store cases start with a fresh directory created by the writer, stop it before opening the reader, and check content rather than only a successful startup. No test points at an existing data directory. The three-replica case terminates only its own leader process, after both other replicas report current. This is a controlled handover, not a crash, partition or fault-injection campaign.

## Traceability

See [COVERAGE.md](COVERAGE.md) for scope and explicit remaining evidence. [inventory.json](inventory.json) lists the upstream files, registrations and anchors for every test group. They are not upstream unit-test execution results. To reproduce or annotate the inventory, optionally check out the source and use a **full** differential report from this exact harness:

    git clone --depth 1 --branch v2.15.4 https://github.com/nats-io/nats-server.git upstream
    python3 inventory.py
    python3 inventory.py --report report-full.json --markdown report-full.md

The inventory reads Git blobs from the verified commit, not local working-tree edits. The source counts include generated code and platform-specific files; aliases count as names, not distinct behaviors. A release decision also needs the uninstrumented scenarios listed in the trace, cross-platform validation, resource testing and independent client coverage.
