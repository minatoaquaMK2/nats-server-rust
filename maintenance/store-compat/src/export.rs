// Copyright The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: staged rebuild for the strictly delimited compatibility subset.

use crate::format::{self, MAX_SEQUENCE, RECORD_OVERHEAD};
use crate::io::Reader;
use crate::{
    import_stream, Consumer, Error, ImportedStream, Result, SNAPSHOT_FORMAT, UPSTREAM_REVISION,
};
use rustix::fs::{RenameFlags, CWD};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

pub const MAX_BYTES: u64 = 8 * 1024 * 1024;
pub const MAX_ITEMS: usize = 200_000;
const NON_REPLICA_METADATA_LIMIT: usize = 4 * 1024 * 1024;

/// Rebuild one stream into a *new* destination whose final component equals
/// the source stream name. Use only in a separate, stopped Go store fixture or
/// backup tree. No native Rust live-state conversion is performed.
pub fn export_go_stream(snapshot: &ImportedStream, dest: impl AsRef<Path>) -> Result<()> {
    let dest = dest.as_ref();
    validate(snapshot, dest)?;
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Reader::new(0).check_ancestors(parent)?;
    match fs::symlink_metadata(dest) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Ok(_) => return Err(Error::Invalid("destination already exists")),
        Err(e) => return Err(e.into()),
    }
    let parent_fd = File::open(parent)?;
    let stage = tempfile::Builder::new()
        .prefix(".nats-store-stage-")
        .tempdir_in(parent)?;
    let basename = dest
        .file_name()
        .ok_or(Error::Invalid("missing destination basename"))?;
    let dir = stage.path().join(basename);
    encode(snapshot, &dir)?;
    rustix::fs::renameat_with(CWD, &dir, &parent_fd, basename, RenameFlags::NOREPLACE)
        .map_err(std::io::Error::from)?;
    parent_fd.sync_all()?;
    Ok(())
}

/// Write and verify one block, index, metadata and consumer state in a new
/// directory inside the caller's private staging area. The owner publishes
/// the account tree only after this succeeds. Partial output on error is
/// disposable. Never pass a live stream directory.
pub fn write_go_checkpoint(snapshot: &ImportedStream, dir: &Path) -> Result<()> {
    validate(snapshot, dir)?;
    Reader::new(0).check_ancestors(dir.parent().ok_or(Error::Invalid("missing parent"))?)?;
    encode(snapshot, dir)
}

fn validate(snapshot: &ImportedStream, dest: &Path) -> Result<()> {
    if snapshot.format != SNAPSHOT_FORMAT || snapshot.upstream_revision != UPSTREAM_REVISION {
        return Err(Error::Unsupported(
            "unrecognized normalized snapshot version",
        ));
    }
    crate::import::valid_name(&snapshot.name)?;
    if dest.file_name().and_then(|n| n.to_str()) != Some(snapshot.name.as_str()) {
        return Err(Error::Invalid(
            "destination basename must equal stream name",
        ));
    }
    if snapshot
        .metadata
        .get("retention")
        .and_then(serde_json::Value::as_str)
        != Some("limits")
        || snapshot
            .metadata
            .get("max_age")
            .and_then(serde_json::Value::as_i64)
            != Some(0)
    {
        return Err(Error::Unsupported(
            "export currently requires limits retention and no max_age",
        ));
    }
    if snapshot.state.live_bytes > MAX_BYTES
        || snapshot.messages.len() > MAX_ITEMS
        || snapshot.consumers.len() > 4096
    {
        return Err(Error::Limit("one-block stream export"));
    }
    Ok(())
}

fn encode(snapshot: &ImportedStream, dir: &Path) -> Result<()> {
    mkdir(dir)?;
    let msgs = dir.join("msgs");
    let obs = dir.join("obs");
    mkdir(&msgs)?;
    mkdir(&obs)?;
    write_meta(dir, format::key(&snapshot.name), &snapshot.metadata)?;
    let state = &snapshot.state;
    if state.last_sequence > MAX_SEQUENCE || state.first_sequence > MAX_SEQUENCE + 1 {
        return Err(Error::Invalid("invalid stream sequence extent for export"));
    }
    if (snapshot.messages.is_empty()
        && ((state.last_sequence > 0 && state.first_sequence != state.last_sequence + 1)
            || state.first_timestamp_nanoseconds.is_some()
            || !state.deleted_ranges.is_empty()))
        || (!snapshot.messages.is_empty()
            && snapshot.messages.first().map(|x| x.sequence) != Some(state.first_sequence))
    {
        return Err(Error::Invalid(
            "inconsistent exported stream first sequence",
        ));
    }
    let mut blk_writer = BufWriter::new(new_file(&msgs.join("1.blk"))?);
    let key = format::key(&format!("{}-1", snapshot.name));
    let mut final_checksum = [0u8; 8];
    let mut count_by_subject = BTreeMap::<&str, u64>::new();
    let mut nbytes = 0u64;
    let mut previous = 0;
    for m in &snapshot.messages {
        if m.sequence <= previous || m.sequence > state.last_sequence {
            return Err(Error::Invalid("nonmonotonic exported messages"));
        }
        format::valid_subject(m.subject.as_bytes())?;
        previous = m.sequence;
        let (checksum, len) = record(
            &mut blk_writer,
            key,
            m.sequence,
            m.timestamp_nanoseconds,
            m.subject.as_bytes(),
            &m.headers,
            &m.payload,
        )?;
        final_checksum = checksum;
        nbytes = nbytes
            .checked_add(len as u64)
            .ok_or(Error::Limit("exported block"))?;
        if nbytes > MAX_BYTES {
            return Err(Error::Limit("exported live block"));
        }
        *count_by_subject.entry(&m.subject).or_insert(0) += 1;
    }
    if nbytes != state.live_bytes
        || count_by_subject
            .iter()
            .map(|(n, c)| (*n, *c))
            .ne(state.subject_counts.iter().map(|(n, c)| (n.as_str(), *c)))
    {
        return Err(Error::Invalid(
            "snapshot summaries disagree with its messages",
        ));
    }
    let mut after = state.first_sequence;
    let mut missing = 0usize;
    let mut valid_ranges = Vec::new();
    for m in &snapshot.messages {
        if after < m.sequence {
            valid_ranges.push((after, m.sequence - 1));
        }
        after = m.sequence + 1;
    }
    if !snapshot.messages.is_empty() && after <= state.last_sequence {
        valid_ranges.push((after, state.last_sequence));
    }
    if valid_ranges
        .into_iter()
        .ne(state.deleted_ranges.iter().map(|r| (r.first, r.last)))
    {
        return Err(Error::Invalid(
            "exported missing sequences do not match messages",
        ));
    }
    let mut deletion_nodes = BTreeMap::<u64, [u64; 32]>::new();
    for r in &state.deleted_ranges {
        let count = r.last + 1 - r.first;
        if count as u128 > MAX_ITEMS.saturating_sub(missing) as u128 {
            return Err(Error::Limit("deletion entries for one-block export"));
        }
        missing += count as usize;
        for n in r.first..=r.last {
            let base = n / 2048 * 2048;
            let offset = n - base;
            deletion_nodes.entry(base).or_insert([0; 32])[(offset / 64) as usize] |=
                1 << (offset % 64);
            // Tombstones for both index-assisted and message-block fallback
            // recovery. Historical deletion timestamps are not in this DTO.
            final_checksum = record(
                &mut blk_writer,
                key,
                n | (1 << 62),
                state.last_timestamp_nanoseconds.unwrap_or(0),
                &[],
                &[],
                &[],
            )?
            .0;
        }
    }
    // A tombstone by itself retains high-water only for an empty block in Go's
    // scan. For a nonempty block with a deleted tail, the erased-record
    // marker advances last sequence/time precisely without returning the body.
    if !snapshot.messages.is_empty() && previous < state.last_sequence {
        final_checksum = record(
            &mut blk_writer,
            key,
            state.last_sequence | (1 << 63),
            state.last_timestamp_nanoseconds.unwrap_or(0),
            &[],
            &[],
            &[],
        )?
        .0;
    }
    if snapshot.messages.is_empty() && state.last_sequence != 0 {
        final_checksum = record(
            &mut blk_writer,
            key,
            state.last_sequence | (1 << 62),
            state.last_timestamp_nanoseconds.unwrap_or(0),
            &[],
            &[],
            &[],
        )?
        .0;
    }
    blk_writer.flush()?;
    blk_writer.get_ref().sync_all()?;
    let t0 = state.first_timestamp_nanoseconds.unwrap_or(0);
    let t1 = state.last_timestamp_nanoseconds.unwrap_or(0);
    let mut index = vec![11, 4];
    uvar(&mut index, snapshot.messages.len() as u64);
    uvar(&mut index, state.live_bytes);
    uvar(&mut index, state.first_sequence);
    ivar(&mut index, t0);
    uvar(&mut index, state.last_sequence);
    ivar(&mut index, t1);
    uvar(&mut index, count_by_subject.len() as u64);
    for (s, n) in count_by_subject {
        uvar(&mut index, s.len() as u64);
        index.extend_from_slice(s.as_bytes());
        uvar(&mut index, n);
        uvar(&mut index, 1);
        uvar(&mut index, 1);
    }
    uvar(&mut index, 1); // one block
    uvar(&mut index, 1); // block ID
    uvar(&mut index, nbytes);
    uvar(&mut index, state.first_sequence.max(1));
    ivar(&mut index, 0); // block first time minus stream first time
    uvar(&mut index, state.last_sequence);
    ivar(
        &mut index,
        t1.checked_sub(t0)
            .ok_or(Error::Invalid("block time delta overflows"))?,
    );
    uvar(&mut index, missing as u64);
    uvar(&mut index, 0); // no TTLs
    uvar(&mut index, 0); // no scheduled messages
    if missing > 0 {
        index.extend([22, 2]);
        index.extend((deletion_nodes.len() as u32).to_le_bytes());
        index.extend((missing as u32).to_le_bytes());
        let sorted: Vec<_> = deletion_nodes.iter().collect();
        encode_tree(&mut index, &sorted);
    }
    uvar(&mut index, 1);
    index.extend(final_checksum);
    let checksum = format::hash(format::key(&snapshot.name), &[&index]);
    index.extend(checksum);
    write(&msgs.join("index.db"), &index)?;
    for (name, consumer) in &snapshot.consumers {
        crate::import::valid_name(name)?;
        let dir = obs.join(name);
        mkdir(&dir)?;
        write_meta(
            &dir,
            format::key(&format!("{}/{name}", snapshot.name)),
            &consumer.metadata,
        )?;
        write_consumer(&dir, consumer)?;
        File::open(dir)?.sync_all()?;
    }
    File::open(&msgs)?.sync_all()?;
    File::open(&obs)?.sync_all()?;
    File::open(dir)?.sync_all()?;
    let validated = import_stream(dir)?;
    // The new bytes have been strict-reimported before publication. Compare
    // semantic fields, but not old physical erase records or block layout.
    if validated.name != snapshot.name
        || validated.created != snapshot.created
        || validated.messages != snapshot.messages
        || validated.metadata != snapshot.metadata
        || validated.consumers != snapshot.consumers
        || validated.state.first_sequence != state.first_sequence
        || validated.state.last_sequence != state.last_sequence
        || validated.state.first_timestamp_nanoseconds != state.first_timestamp_nanoseconds
        || validated.state.last_timestamp_nanoseconds != state.last_timestamp_nanoseconds
        || validated.state.deleted_ranges != state.deleted_ranges
    {
        return Err(Error::Invalid(
            "rebuilt store did not re-import equivalently",
        ));
    }
    Ok(())
}

fn uvar(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
fn ivar(out: &mut Vec<u8>, n: i64) {
    uvar(out, ((n as u64) << 1) ^ ((n >> 63) as u64));
}
fn mkdir(path: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    Ok(())
}
fn new_file(path: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}
fn write(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = new_file(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
fn write_meta(path: &Path, key: highway::Key, m: &serde_json::Value) -> Result<()> {
    let json = serde_json::to_vec(m)?;
    if json.len() > NON_REPLICA_METADATA_LIMIT {
        return Err(Error::Limit("metadata export"));
    }
    let digest = format::hash(key, &[&json])
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    write(&path.join("meta.inf"), &json)?;
    write(&path.join("meta.sum"), digest.as_bytes())
}
fn record(
    out: &mut impl Write,
    key: highway::Key,
    seq: u64,
    ts: i64,
    subject: &[u8],
    headers: &[u8],
    payload: &[u8],
) -> Result<([u8; 8], usize)> {
    let slen = u16::try_from(subject.len()).map_err(|_| Error::Limit("subject length"))?;
    let hlen = u32::try_from(headers.len()).map_err(|_| Error::Limit("header length"))?;
    let extra = if hlen != 0 { 4 } else { 0 };
    let len = RECORD_OVERHEAD
        .checked_add(subject.len())
        .and_then(|n| n.checked_add(payload.len()))
        .and_then(|n| n.checked_add(extra))
        .and_then(|n| n.checked_add(headers.len()))
        .filter(|&n| n as u64 <= MAX_BYTES)
        .ok_or(Error::Limit("record size for one-block export"))?;
    let len_flags = (len as u32) | ((hlen != 0) as u32) << 31;
    let seq = seq.to_le_bytes();
    let ts = ts.to_le_bytes();
    let checksum = format::hash(key, &[&seq, &ts, subject, headers, payload]);
    out.write_all(&len_flags.to_le_bytes())?;
    out.write_all(&seq)?;
    out.write_all(&ts)?;
    out.write_all(&slen.to_le_bytes())?;
    out.write_all(subject)?;
    if hlen != 0 {
        out.write_all(&hlen.to_le_bytes())?;
        out.write_all(headers)?;
    }
    out.write_all(payload)?;
    out.write_all(&checksum)?;
    Ok((checksum, len))
}
fn encode_tree(out: &mut Vec<u8>, tree: &[(&u64, &[u64; 32])]) {
    if tree.is_empty() {
        return;
    }
    let mid = tree.len() / 2;
    let (base, words) = tree[mid];
    let height = (usize::BITS - tree.len().leading_zeros()) as u16;
    out.extend(base.to_le_bytes());
    for word in words {
        out.extend(word.to_le_bytes());
    }
    out.extend(height.to_le_bytes());
    encode_tree(out, &tree[..mid]);
    encode_tree(out, &tree[mid + 1..]);
}
fn write_consumer(dir: &Path, c: &Consumer) -> Result<()> {
    if c.pending.len().saturating_add(c.redelivered.len()) > MAX_ITEMS {
        return Err(Error::Limit("consumer export state"));
    }
    let mut out = vec![22, 2];
    for n in [
        c.ack_floor.consumer,
        c.ack_floor.stream,
        c.delivered.consumer,
        c.delivered.stream,
        c.pending.len() as u64,
    ] {
        uvar(&mut out, n);
    }
    if !c.pending.is_empty() {
        ivar(&mut out, 0);
    }
    for (&stream, pending) in &c.pending {
        let stream_offset = stream
            .checked_sub(c.ack_floor.stream)
            .ok_or(Error::Invalid("pending below ACK floor"))?;
        uvar(&mut out, stream_offset);
        uvar(
            &mut out,
            pending.consumer_sequence.wrapping_sub(c.ack_floor.consumer),
        );
        if pending.timestamp_nanoseconds % 1_000_000_000 != 0 {
            return Err(Error::Unsupported(
                "Go pending times have second resolution",
            ));
        }
        ivar(&mut out, -(pending.timestamp_nanoseconds / 1_000_000_000));
    }
    uvar(&mut out, c.redelivered.len() as u64);
    for (&stream, &n) in &c.redelivered {
        let offset = stream
            .checked_sub(c.ack_floor.stream)
            .ok_or(Error::Invalid("redelivery below ACK floor"))?;
        uvar(&mut out, offset);
        uvar(&mut out, n);
    }
    write(&dir.join("o.dat"), &out)
}

/// Rebuild from the normalized JSON written by the import CLI; this is an
/// explicit and separate conversion, not automatic store opening.
pub fn export_snapshot_file(input: impl AsRef<Path>, dest: impl AsRef<Path>) -> Result<()> {
    let input = input.as_ref();
    let mut reader = Reader::new(64 * 1024 * 1024);
    if let Some(parent) = input.parent().filter(|x| !x.as_os_str().is_empty()) {
        reader.check_ancestors(parent)?;
    }
    let bytes = reader.read(input, 64 * 1024 * 1024)?;
    reader.finish()?;
    let snapshot = serde_json::from_slice(&bytes)?;
    export_go_stream(&snapshot, dest)
}
