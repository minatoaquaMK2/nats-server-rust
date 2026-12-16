# Offline native-service migration: verified acceptance

Official Go oracle: v2.15.4 Linux amd64, SHA-256
4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c.
Native receiver executable SHA-256:
cbe492250587f4663b2845c435ecdce8db34d2d99b4047c409b9cb161d9d2a2d.
Native JetStream code/schema checkpoint: 720710381081f18a58d8c8b594b9e0c7506bdb4f.
No diff in native Engine source against that checkpoint during verification.

## End-to-end observed

1. Official Go produced DATA, MULTI, EMPTY and PURGED; stored two durable
   consumers, binary body, raw headers, timestamps, prefixes and interior/tail
   deletion gaps, including a secure erase. Both source copies were stopped
   before conversion or fingerprinting.
2. Explicit offline conversion created a new native store. An actual Rust
   server loaded it and matched Go's stream configurations, sequences,
   deletion details, message bodies/headers/time, and delivered, ACK floor,
   pending and redelivery counters. Dedup lookup of a retained Go ID worked.
3. The Rust process pulled and ACKed stream sequence 6; ACKed imported pending
   sequences 2 and 3; appended a native-origin binary/header record at
   sequence 9 and created a fifth stream. After restart its durable delivery
   and ACK floor were both consumer sequence 4 / stream sequence 6.
4. Explicit offline conversion of that stopped native copy built a new Go
   store. The official Go process matched native wire-observed state for all
   five streams, including the new native-origin data and timestamps. It pulled
   and ACKed stream sequence 7 (consumer sequence 5). After Go restarted,
   that ACK floor was still 5/7; the next pull was stream sequence 9, with the
   exact native binary body and raw headers. Next append got sequence 10.

Both original source copies preserved file identity, mode, mtime and contents.
Existing destinations in both directions were rejected without changes;
target-inside-source, locked native source, unsupported consumer cursor and
irrecoverable native dedup history produced no destination. The direct raw
Go store stayed rejected at normal Rust server startup.

## Reproduce
The migration binary also built offline under Rust 1.85.1 and passed the
same receiving-service acceptance harness. Clippy with deny-warnings passed.

From this crate with the pinned workspace dependency available:

    cargo build --locked --offline
    cargo clippy --locked --offline --all-targets -- -D warnings

From the parent crate:

    python3 tools/migrate_services.py /path/to/pinned/go/nats-server \
      /path/to/native/nats-server native-bridge/target/debug/nats-native-store-bridge

Both directions are scoped, explicit offline copies. No claim is made about
live migration, raw on-disk interchange, data from an existing user or
production store, unsupported captured state, or full NATS server parity.
