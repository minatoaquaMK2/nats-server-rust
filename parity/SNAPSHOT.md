# Snapshot API compatibility

Place snapshot_check.py alongside parity.py. The three cases probe public JetStream snapshot and restore endpoints. They are separate from the fixed 137 cases, direct file-store reuse, read-only import and cluster replication.

    python3 -B snapshot_check.py --oracle-only --report report-snapshot-go.json
    python3 -B snapshot_check.py --rust ../target/debug/nats-server --report report-snapshot.json

- native: candidate snapshot, candidate restore.
- read_go_snapshot: official Go snapshot, candidate restore.
- write_go_snapshot: candidate snapshot, official Go restore.

Each reference control is a new Go-to-Go transfer. Every writer creates a file-backed stream, an explicit-ACK durable and two different messages, including an 8 KiB binary body with a header. The first delivery is acknowledged before capture. The receiver gathers 1 KiB or smaller chunks and acknowledges flow-control requests. A separate process restores into a fresh directory using the returned upload subject, an 800-byte chunk size and a final empty request. It must report success, expose both original records and the durable ACK floor, and preserve them across a clean restart. The resumed consumer must receive the second record with its header and bytes unchanged, acknowledge it and allow the next sequence to be committed.

All input comes directly from a broker in this local fixture. There is no option to open a production snapshot, connect to an outside endpoint or use an existing store. The test does not assume identical archive bytes, and a MATCH does not demonstrate compatibility with every stream configuration, historical version, encrypted store or replicated deployment. A no-responder result is a failed case, not a skip.
