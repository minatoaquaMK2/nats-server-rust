# Pinned subset: nats-server v2.15.4 JetStream FileStore

Reference commit 0045630c9d65e23d6173642b071d4c5d78d0de87. These file formats
are implementation details, not stable public JetStream protocol versions.

## Existing import command

Pass a specific stream directory from a cleanly stopped, trusted and
quiescent on-disk copy. This tool does not start a server, scan the live
store root, repair it, or replace the Rust server's startup guard. Source
files are opened read-only. Symlinks, encrypted stores, compressed blocks,
partial/stale snapshots, and unsupported file types or layout markers are
refused. The importer is not crash recovery.

The initial supported subset is an unencrypted, uncompressed,
single-replica file stream, its version-4 full-state stream index, and its
version-2 consumer state. Counts, files and decoded output have explicit
bounds. Metadata is preserved losslessly as parsed JSON. JSON formatting
and original file metadata are not part of the normalized archive. Retention
and consumer configuration are preserved as data, not reinterpreted as a
running server. The tool surfaces no data prior to successful validation.

## Bytes and cross-checks

- Stream metadata: meta.inf UTF-8 JSON; meta.sum hex of the little-endian
  HighwayHash64 digest, keyed with SHA-256(stream name). Consumer key is
  SHA-256(stream name + "/" + consumer directory name). No encryption key
  files are accepted.
- Stream index: 11,4 followed by Go unsigned and signed (zig-zag) varints
  for stream state; per-subject count / first / last block ID; per-block
  extent, bytes, relative times, deletion count, TTL and schedule counts;
  AVL sequence-set state when deleted entries exist. Trailer identifies
  the last block and stores its last record checksum. The stream-keyed
  HighwayHash64 digest covers the complete index before the digest itself.
- Deletion set: AVL magic 22/version 2; little-endian node and item counts;
  each node has a uint64 base, 32 little-endian uint64 bitmap words, and
  a little-endian uint16 height. Membership comes from the bits, not the
  height. Validate sizes, non-overlap, membership and agreement with index
  and observed live bytes; do not trust counts or tree structure alone.
- Block records: little-endian length (bit 31 signals headers), uint64
  sequence, int64 nanosecond UNIX timestamp, uint16 subject length, and
  subject bytes. With headers, a uint32 length precedes the raw header
  payload. The payload is followed by the 8-byte HighwayHash64 checksum,
  keyed with SHA-256(stream name + "-" + decimal block ID). The hash covers
  sequence, timestamp, subject and header/body bytes, but not length fields.
  Lengths and subject validity therefore need independent validation.
  Bits 63 and 62 in sequence mark erased and tombstone records, respectively.
- Consumer o.dat uses 22,2 and Go varints for ACK-floor consumer/stream,
  delivered consumer/stream, length and entries of the pending set,
  relative sequence and timestamp values, and redelivery counts. No
  checksum covers this file upstream. Its pending timestamps have second
  resolution after a clean restart. Cross-check byte bounds, uniqueness,
  signed arithmetic and sequence ranges; do not claim content authentication.

Live messages, deleted ranges, stream high-water sequence and timestamps,
and the consumer's explicit durable state are distinct. A purged stream
can have no live bytes while retaining a nonzero last assigned sequence.
Historical removed subjects/messages and transient server state unavailable
in this store subset are not reconstructed.

## Single-stream view

The Rust library's `ReadOnlyFileStore` has a narrower input contract than
the import command. Start at a quiescent copy of the **base** Go store.
Every level below that base has exactly the entries shown here.

```text
jetstream/$G/streams/NAME/
    meta.inf
    meta.sum
    msgs/
        index.db
        <positive decimal block ID>.blk  (one per indexed block)
    obs/                                (empty)
```

The v2.15.4 profile requires one subject pattern, one replica, file storage,
no compression, limits retention, old-message discard, zero maximum age
and the default two-minute duplicate window. A positive maximum byte count
is allowed if it covers the live bytes. Other limits and flags must match
the plain stream defaults, with empty consumer limits and required API
level 0. The metadata must be a checksummed Go JSON object with a UTC
creation time. The reader rejects duplicate or unrecognized fields,
subjects outside the configured pattern, extra accounts or streams,
consumers, key files, symlinks, hard-linked files, special files, mixed
stores and partial snapshots. It never tries to rebuild an absent index.

The standalone reader uses the importer's record and index decoders.
The maximum assigned sequence and its indexed time must agree with the
populated blocks and final block, including a deleted tail. Empty earlier
blocks can carry tombstones. A pristine stream can have first sequence
0 or 1 and last sequence 0. A purged stream can have first sequence
`last + 1`. A missing sequence returns `None`. There is no renumbering.
Input is limited to 256 MiB, 64 MiB per block, 32 MiB per record,
4,096 blocks and 1,000,000 records. The caller can lower these bounds.
Metadata and file identity are checked again before the view is returned.
The source must remain quiescent. Ordinary reads can update access times.

The production references are pinned to
[metadata](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L1019-L1075),
[stream state recovery](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L2048-L2340),
[record encoding](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L7996-L8045),
[full-state encoding](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/filestore.go#L12771-L12888)
and [deletion sets](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/avl/seqset.go#L328-L440).
