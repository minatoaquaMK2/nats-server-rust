# Deterministic functional replay

Place replay.py and verify_replay.py alongside parity.py. This is separate from the fixed operational checks. The workload consists only of valid client operations against fresh local servers. Each seeded scenario is executed first on the pinned Go reference and then on a frozen copy of the candidate. A model disagreement with Go is a failed baseline, not candidate evidence.

    python3 -B replay.py --rust ../target/debug/nats-server \
      --seeds 13 71 2026 42 7 1701 65537 113 --steps 500 \
      --traces trace-run-01 --report report-replay.json
    python3 -B verify_replay.py report-replay.json trace-run-01

Use a **new** trace directory. For example, to reproduce the explicit ACK scenario at seed 13, retaining its original restart boundaries:

    python3 -B replay.py --rust ../target/debug/nats-server \
      --model explicit --seeds 13 --steps 500 \
      --traces trace-explicit-13 --report report-explicit-13.json

Keep the same planned step count; changing it moves restart points. The report records the candidate hash, model and harness digests, per-seed action counts and input hashes. Each JSONL file contains only synthetic operations: payloads are hexadecimal, subscriptions use logical client numbers, and ACKs use the sequence tracked by the model. The verifier checks one reference and one candidate trace per seed, byte equality, hashes, assertion results and matrix completeness. A nonmatching trace fails; it is not silently retried. The failed operation, step and semantic discrepancy are in the report. A successful run means the observed state met the stated invariants for these traces, not an exhaustive proof.

- **core**: five TCP clients with independent echo/header capabilities; live wildcard subscriptions, queue members, binary and UTF-8 payloads, reply addresses, immediate unsubscribe and lifetime delivery limits. The model checks exact ordinary recipient sets and exactly one eligible recipient per matching queue, not a specific random winner. Only ordinary subscriptions receive finite budgets so queue randomness cannot affect the next state.
- **stream**: a file stream with total and per-subject limits. Track retained sequence numbers, subjects, payloads, headers, deletes, filtered purges with keep, eviction and two clean restarts. Compare stream state after each scheduled step and retained contents at reopens and completion.
- **explicit**: track durable delivery, out-of-order per-message ACKs, the lowest pending sequence and ACK floor. The replay handles previously delivered records after clean restart, drains pending ACKs, then checks the final reopened position.
- **cumulative**: the same scenario family, but ACKs clear all outstanding records through the selected sequence. The model checks that the ACK floor and number of outstanding records move together.

The consumer models have no redelivery timer during the ordinary bounded run (five-minute ack wait). The reference may acknowledge a publication just before updating its consumer's undelivered counter. Only that read-only counter may converge, for at most 500 ms; other state, operations and returned frames are checked immediately. Retries do not reissue mutations. Three hundred seconds is not a workload target: keep each seed short; delivery-deadline behavior is checked by separate probes.

Four models × eight seeds × 500 planned steps = 16,000 logical steps on each implementation. Setup, validation reads, reopens and the final ACK drain are extra operations. Do not add these steps to the count of independent test cases or treat them as a completion percentage.
