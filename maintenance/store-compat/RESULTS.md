# Verification run: NATS v2.15.4 FileStore bridge

Oracle: official Linux amd64 v2.15.4 executable, SHA-256
4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c.
Reference source revision 0045630c9d65e23d6173642b071d4c5d78d0de87.

- Read/import parity: **4/4** clean Go streams matched live API state,
  metadata creation timestamps, retained raw header/body bytes and exact
  message timestamps, including 2 durable consumers and persisted
  pending/redelivery state. No source file content, identity, mode or
  mtime was changed by the implementation. The harness compares identity, content,
  mode and mtime before/after, excluding access times.
- Error handling: **13/13** mutated or unsupported synthetic copies
  refused explicitly without partial output or source writes. Includes
  corruption, truncation, missing/stale-incompatible layout, unsupported
  encryption/compression, staged files and symlinks.
- Go-load round trip: **4/4** isolated one-block reconstructions accepted
  by pinned Go, with matching API state. Retained message ID dedup,
  continuation of a durable pull, next sequence append to all four
  and a further Go restart all passed. Destination overwrite refused.
- Rust 1.85.1 offline regressions: **6/6** on checked-in synthetic Go fixture
  and temporary copies; Clippy with deny-warnings passed.
- Reconstructed tail required an erased high-water marker as well as
  a deletion tombstone for a nonempty block. Without it, the initial
  attempt re-imported in Rust but official Go reduced the latest
  sequence during recovery. The external-load regression covers this.

The bridge was not added to either server's startup flow. No production
or existing user data was opened. This establishes a bounded two-way
conversion between Go FileStore and neutral Rust JSON, not raw native
Rust server-store interchangeability, byte-for-byte layout equivalence,
or complete JetStream data migration.
