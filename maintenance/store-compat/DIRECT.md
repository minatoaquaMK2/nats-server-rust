# Explicit cold FileStore takeover on Linux

This is an opt-in profile for **disposable, single-host test disks**. It lets
the ordinary Rust broker consume a cleanly stopped Go nats-server v2.15.4
checkpoint and write subsequent changes to the same Go-format path. Opening,
reading and answering a duplicate ID leave the checkpoint in place. The first
real change replaces the whole `jetstream` generation. Keep an independent
backup. Never use this procedure on production data.

## Required ownership transition

1. Use an isolated local filesystem, a dedicated unprivileged service UID and
   a trusted private parent. Stop the old broker completely, wait for exit and
   disable restart jobs. Exclude all other writers including privileged and
   same-UID agents. A responsive port, an absent listener and a Rust lock say
   nothing about a Go service's ownership of the data.
2. Independently verify the checkpoint, stream and any durable progress. Keep
   a trusted manifest outside the store. The real parent of the absolute
   `store_dir` and the directory itself must belong to the service UID with
   mode `0700`. All ancestors must be real directories. Under `store_dir`
   there must be exactly one directory named `jetstream`. The operator seals
   that directory and every nested directory with mode `0500` and each regular
   file with mode `0400` before admission. These modes must persist during
   service and across restarts. Hard links, symlinks and special files are
   rejected. The broker never changes permissions to admit an input.
3. Supply the operator's expected receipt in the same JetStream block as the
   absolute path. Use `-t -c file.conf` for syntax checking and `-c file.conf`
   for the actual open. The fixture below generates this configuration in a
   new laboratory directory. The value in angle brackets is a placeholder.

```conf
jetstream {
    store_dir: "/private-lab/run/store"
    rust_go_filestore: {
        mode: "takeover"
        sha256: "<64 lowercase hex digits>"
    }
}
```

For one existing durable, add both `durable: "C"` and `ack_floor: 1` inside
the takeover map using independently recorded values. Both fields are absent
for a stream without consumers. Treat `o.dat` as unchecksummed. Never infer
the expected floor from it. The consumer name and nonzero, fully acknowledged
prefix must match exactly. This profile refuses outstanding deliveries,
redeliveries, missing state or any position it cannot represent. Take care
when creating a consumer or interrupting a pull. A new zero floor or a
pending message can make the resulting generation ineligible for this opener.

The root lock coordinates cooperating Rust servers. The pinned Go broker
checks writability under `store_dir/jetstream` at startup. Sealing prevents
that check from succeeding under the tested UID. A Linux read lease on every
file also checks for pre-existing writable opens, which a permission change
alone cannot revoke. The broker checks file identities, content, permissions
and retained leases again before returning success. [Linux file leases](https://man7.org/linux/man-pages/man2/F_SETLEASE.2const.html)
can be broken. The operator must still enforce exclusive use and a stopped
source. Root, override capabilities, changes to modes, mounts or ACLs, shared
storage, other server versions and live handoff are outside this contract.

## Receipt and scope

[The receipt function](tools/takeover_digest.py) accepts the JSON object
produced by [the fixture manifest](tools/read_stream.py) on standard input.
It reads no store and confers no trust. Use an independently approved manifest
of the quiescent generation. The receipt binds device and inode as well as
content. Permissions are checked separately. The SHA-256 input is as follows.

* The ASCII string `NATS-GO-TAKEOVER`, one byte `01`, then little-endian
  unsigned 64-bit device and inode numbers for `store_dir`.
* In depth-first byte-sorted component order, each entry rooted at
  `jetstream`, starting with the empty relative name. Encode the little-endian
  unsigned 32-bit name length in bytes, relative name bytes, device and inode as
  above, then `D` for a directory or `F` plus 32 binary SHA-256 bytes for a file.

A replacement inode, copy or remount can change the receipt. It provides
neither a signature nor an independent history of past writes. Protect the
configuration and trusted checkpoint information separately. After a mutation,
stop and review the new complete generation and progress before approving a
new pin for Rust. Never automatically re-pin on startup or after an error.

The [writer restrictions](WRITE.md#supported-operations) apply. Admission
requires one nonempty default file stream in `$G`, one subject pattern,
contiguous history from 1, one `msgs/1.blk`, its verified index and a complete
metadata pair. The limits are 8 MiB per encoded block and 200,000 records.
An in-memory round trip must reproduce all parsed state. Encryption, compressed
stores, holes, additional accounts, clusters, MQTT and mixed storage are
excluded. The filesystem check permits the local Linux ext family, tmpfs and
ramfs with effective read leases, directory sync and atomic exchange.
Memory-backed filesystems carry no reboot durability. The disk regression
uses ext4 and clean unmounts. Power loss remains untested.

Each commit syncs the staged contents, seals and syncs them, acquires leases,
then uses `RENAME_EXCHANGE`, syncs the parent, removes the displaced generation
and syncs again before success. An I/O error fences the engine. A missing
reply can leave a complete new generation. Check the actual generation and
use the same message ID for retries inside the deduplication window. A pending
sibling or uncertain identity requires independent inspection. The broker
refuses to promote, repair or delete ambiguous history on startup.

**Disable** by stopping the broker and removing the takeover setting. Ordinary
Rust startup keeps its refusal of populated Go stores. Use a separate empty
root for native Rust. To return a verified, clean synthetic generation to Go,
wait for Rust to exit and restore the test tree's Go-writable private modes
only after inspection. The [wire fixture](tools/direct.py) exercises both
directions. The `"create"` writer, offline bridge and public archive API each
have separate entry points. None of these opt-in results close an ordinary
`interop.*` case.

## Repeat locally

Use a dedicated non-root Linux x86-64 environment with Python 3.11+, strace,
offline Cargo inputs and Rust 1.88.0. `GO_ORACLE` is the absolute path to the
pinned upstream test binary. Each output directory below must be new. These
tests generate all disks themselves. The order test needs permission to trace
its own children.

```sh
./maintenance/store-compat/test_logic.sh
cargo test --locked --offline -p nats-rust-jetstream --lib
cargo build --locked --offline --release --bin nats-server
lab=$(mktemp -d)
server="$PWD/target/release/nats-server"
python3 -B maintenance/store-compat/tools/direct.py --trace-exec \
  --oracle "$GO_ORACLE" --server "$server" --out "$lab/direct"
python3 -B maintenance/store-compat/tools/takeover_digest.py \
  < "$lab/direct/disks/clean/sealed.json"
python3 -B maintenance/store-compat/tools/direct_order.py \
  --oracle "$GO_ORACLE" --server "$server" --out "$lab/order"
```

The direct tests use only temporary files, local broker processes and
loopback sockets. The Rust engine tests separately check the state and error
paths without a network or Go process.
