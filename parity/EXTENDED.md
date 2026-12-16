# Extended checks (separate from the baseline)

Install these optional files alongside parity.py. Use the same pinned release and the same Python/OpenSSL environment as the baseline.

    python3 extra.py --list
    python3 extra.py --oracle-only --report report-extra-oracle.json
    python3 extra.py --rust ../target/debug/nats-server --report report-extra.json
    python3 check_store_guard.py --rust ../target/debug/nats-server

The first extension checks live public-ID formatting, client and system-account service responses, additional monitor queries, stream policies, consumer behavior, persistence and routes. It accepts the same suite or exact case selectors as the baseline. All fixtures use fresh local state only. Its reports add the script hash to the baseline harness hash. The extension does not change the baseline counts, and inventory.py intentionally rejects an extension-only report as baseline evidence.

- identity, system: INFO identity shape and API-level projection, user/account discovery, system health, stats, connections and server information, by ping and/or server ID.
- extended_monitor: CID and closed connections, monitoring under a configured base path, live JetStream details and subscription aliases.
- stream: non-default starting sequence, discard policy, message size, publish expectations, per-subject rollup and filtered purge, direct reads, subject summaries, mirror, transformations and age expiration.
- consume: headers-only delivery, interest and work-queue retention, overlapping work-queue rejection, multiple filters, last-per-subject and new-only delivery, batch and out-of-order ACKs, expiration and redelivery.
- recover: persistent deduplication and pending redelivery, non-contiguous sequence recovery and non-persistence of memory streams.
- routed: real headers/replies, separate queue groups, defaults, asynchronous client discovery and a server restart in native and bidirectional Go/Rust pairings.

The second extension is deliberately **not a parity test**. While Go file-store access remains unsupported, it verifies that the candidate refuses a fresh, populated official store without adding or deleting paths or changing any file contents. Go reopens the same fixture, resumes the acknowledged consumer and appends the next sequence. Do not add this guard to interoperability pass counts. If raw-store compatibility is implemented, retire this refusal expectation and keep the baseline interop checks.

For reproducible evidence across a concurrent build, run both suites against one candidate snapshot:

    python3 matrix.py --rust ../target/debug/nats-server --out reports

The matrix writes separate baseline, extension and guard reports. It also writes a compact JSON summary that verifies both reports refer to the same candidate. A discrepancy in either suite is an overall failure. The default guard is for a port explicitly rejecting the official store format; use --no-refusal-guard after implementing actual raw-store interoperability.

## Harness revision 2: STATSZ synchronization

The system-account STATSZ check now polls the server's own CONNZ response for at most two seconds until exactly the real protocol client's CID remains. The earlier TCP readiness connection can otherwise appear transiently in the official broker's first statistics response. After the barrier, one STATSZ response must show exactly one connection, active account and active server; no additional connections are filtered, counters normalized away, or statistics retried. The 54 case IDs and baseline remain unchanged. The extension script hash in every report distinguishes this revision.
