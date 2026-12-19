// Copyright The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: bounded import and cross-file validation. See NOTICE.

use crate::format::{self, Kind, SubjectStats};
use crate::io::Reader;
use crate::{
    Consumer, Error, ImportedStream, Message, Result, SequenceRange, StreamState, SNAPSHOT_FORMAT,
    UPSTREAM_REVISION,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Hard bounds can be lowered for inputs from the caller's trusted backup.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_input_bytes: usize,
    pub max_block_bytes: usize,
    pub max_records: usize,
    pub max_blocks: usize,
    pub max_consumers: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_input_bytes: 256 * 1024 * 1024,
            max_block_bytes: 64 * 1024 * 1024,
            max_records: 1_000_000,
            max_blocks: 4096,
            max_consumers: 4096,
        }
    }
}

pub fn import_stream(path: impl AsRef<Path>) -> Result<ImportedStream> {
    import_stream_with_limits(path, Limits::default())
}

pub fn import_stream_with_limits(path: impl AsRef<Path>, limits: Limits) -> Result<ImportedStream> {
    let root = path.as_ref();
    let mut reader = Reader::new(limits.max_input_bytes);
    reader.check_ancestors(root)?;
    let name = stream_name(&mut reader, root)?;
    let (metadata, created) = metadata(&mut reader, root, format::key(name))?;
    if metadata.get("name").and_then(Value::as_str) != Some(name) {
        return Err(Error::Invalid("stream name differs from directory"));
    }
    if metadata.get("storage").and_then(Value::as_str) != Some("file")
        || metadata.get("compression").and_then(Value::as_str) != Some("none")
        || metadata.get("num_replicas").and_then(Value::as_u64) != Some(1)
        || !off(&metadata, "mirror")
        || !empty_list(&metadata, "sources")
        || !off(&metadata, "allow_msg_ttl")
        || !off(&metadata, "allow_msg_schedules")
        || !off(&metadata, "allow_atomic")
        || !off(&metadata, "allow_batched")
        || !off(&metadata, "allow_msg_counter")
        || !off(&metadata, "subject_delete_marker_ttl")
    {
        return Err(Error::Unsupported(
            "stream configuration outside standalone plain-file subset",
        ));
    }
    let (state, messages) = read_messages(&mut reader, root, name, limits)?;
    let consumers = read_consumers(&mut reader, root, name, limits, state.last_sequence)?;
    // No serialization or destination mutation is done before these checks pass.
    reader.finish()?;
    Ok(ImportedStream {
        format: SNAPSHOT_FORMAT.into(),
        upstream_revision: UPSTREAM_REVISION.into(),
        name: name.into(),
        created,
        metadata,
        messages,
        consumers,
        state,
    })
}

pub(crate) fn stream_name<'a>(reader: &mut Reader, root: &'a Path) -> Result<&'a str> {
    allow(
        &reader.list(root, 8)?,
        &[
            ("meta.inf", false),
            ("meta.sum", false),
            ("msgs", true),
            ("obs", true),
        ],
    )?;
    let name = root
        .file_name()
        .and_then(|x| x.to_str())
        .ok_or(Error::Unsupported("stream directory name"))?;
    valid_name(name)?;
    Ok(name)
}

pub(crate) fn read_messages(
    reader: &mut Reader,
    root: &Path,
    name: &str,
    limits: Limits,
) -> Result<(StreamState, Vec<Message>)> {
    let msgs = root.join("msgs");
    let mut ids = BTreeSet::new();
    let mut index_present = false;
    for (entry, is_dir) in reader.list(&msgs, limits.max_blocks.saturating_add(16))? {
        if is_dir {
            return Err(Error::Unsupported("unexpected message subdirectory"));
        }
        if entry == "index.db" {
            index_present = true;
            continue;
        }
        let Some(prefix) = entry.strip_suffix(".blk") else {
            return Err(Error::Unsupported(
                "unsupported sidecar, staged or encrypted block",
            ));
        };
        let i = prefix
            .parse::<u32>()
            .map_err(|_| Error::Invalid("nondecimal block file name"))?;
        if i == 0 || i.to_string() != prefix || !ids.insert(i) {
            return Err(Error::Invalid("noncanonical or duplicate block file name"));
        }
        if ids.len() > limits.max_blocks {
            return Err(Error::Limit("block file count"));
        }
    }
    if !index_present {
        return Err(Error::Unsupported("clean version-4 stream index required"));
    }
    let index_bytes = reader.read(&msgs.join("index.db"), 32 * 1024 * 1024)?;
    let idx = format::index(
        &index_bytes,
        format::key(name),
        limits.max_records,
        limits.max_blocks,
    )?;
    if ids.iter().copied().ne(idx.blocks.iter().map(|b| b.id)) {
        return Err(Error::Invalid("block file set does not match stream index"));
    }
    let mut messages = Vec::new();
    let mut stats = BTreeMap::<String, SubjectStats>::new();
    let mut tombstone_sequences = BTreeSet::new();
    let mut live_bytes = 0u64;
    let mut prev_live = 0;
    let mut physical_records = 0;
    let mut erased = 0;
    let mut tombstones = 0;
    let mut last_checksum = [0u8; 8];
    for block in &idx.blocks {
        let bytes = reader.read(
            &msgs.join(format!("{}.blk", block.id)),
            limits.max_block_bytes,
        )?;
        let mut stream = format::Block::new(&bytes, format::key(&format!("{name}-{}", block.id)))?;
        let mut prev_record = 0;
        let mut counted = 0;
        let mut block_bytes = 0;
        last_checksum = [0u8; 8];
        while let Some(rec) = stream.next()? {
            physical_records += 1;
            if physical_records > limits.max_records {
                return Err(Error::Limit("physical records"));
            }
            last_checksum = rec.checksum;
            if rec.sequence > idx.last {
                return Err(Error::Invalid("record exceeds stream high-water mark"));
            }
            match rec.kind {
                Kind::Tombstone => {
                    tombstones += 1;
                    tombstone_sequences.insert(rec.sequence);
                    continue;
                }
                Kind::Erased | Kind::Message { .. } => {}
            }
            if rec.sequence <= prev_record || rec.sequence > block.last {
                return Err(Error::Invalid("nonmonotonic message block or stale index"));
            }
            prev_record = rec.sequence;
            let Kind::Message {
                subject,
                headers,
                payload,
            } = rec.kind
            else {
                erased += 1;
                if rec.sequence >= block.first && !block.deleted.contains(&rec.sequence) {
                    return Err(Error::Invalid("erased record absent from deletion state"));
                }
                continue;
            };
            if rec.sequence < block.first || block.deleted.contains(&rec.sequence) {
                continue;
            }
            if rec.sequence <= prev_live || rec.sequence < idx.first {
                return Err(Error::Invalid("nonmonotonic live stream sequences"));
            }
            if rec.sequence == block.first && rec.ts != block.first_ts
                || rec.sequence == block.last && rec.ts != block.last_ts
            {
                return Err(Error::Invalid(
                    "record timestamp disagrees with indexed extent",
                ));
            }
            prev_live = rec.sequence;
            counted += 1;
            block_bytes += rec.bytes as u64;
            let s = stats.entry(subject.to_owned()).or_insert(SubjectStats {
                total: 0,
                first: block.id,
                last: block.id,
            });
            s.total += 1;
            s.last = block.id;
            messages.push(Message {
                sequence: rec.sequence,
                timestamp_nanoseconds: rec.ts,
                subject: subject.to_owned(),
                headers: headers.to_vec(),
                payload: payload.to_vec(),
            });
        }
        if counted != block.last + 1 - block.first - block.deleted.len() as u64
            || block_bytes != block.bytes
        {
            return Err(Error::Invalid(
                "decoded live block count or size disagrees with index",
            ));
        }
        live_bytes += block_bytes;
    }
    if last_checksum != idx.hash {
        return Err(Error::Invalid(
            "last block checksum disagrees with checkpoint; stale index",
        ));
    }
    if live_bytes != idx.bytes || messages.len() as u64 != idx.count || stats != idx.subjects {
        return Err(Error::Invalid(
            "stream counts, bytes or subjects disagree with index",
        ));
    }
    if let Some(first) = messages.first() {
        if first.sequence != idx.first || first.timestamp_nanoseconds != idx.first_ts {
            return Err(Error::Invalid(
                "first live record disagrees with stream index",
            ));
        }
    }
    if messages
        .iter()
        .any(|m| tombstone_sequences.contains(&m.sequence))
    {
        return Err(Error::Invalid("tombstone conflicts with a live record"));
    }
    let mut deleted_ranges = Vec::new();
    let mut after = idx.first;
    if idx.count > 0 {
        for m in &messages {
            if after < m.sequence {
                deleted_ranges.push(SequenceRange {
                    first: after,
                    last: m.sequence - 1,
                });
            }
            after = m.sequence + 1;
        }
        if after <= idx.last {
            deleted_ranges.push(SequenceRange {
                first: after,
                last: idx.last,
            });
        }
    }
    let state = StreamState {
        first_sequence: idx.first,
        last_sequence: idx.last,
        first_timestamp_nanoseconds: (idx.first_ts != 0).then_some(idx.first_ts),
        last_timestamp_nanoseconds: (idx.last_ts != 0).then_some(idx.last_ts),
        live_bytes,
        subject_counts: stats.into_iter().map(|(name, s)| (name, s.total)).collect(),
        deleted_ranges,
        physical_tombstones: tombstones,
        physical_erased_records: erased,
    };
    Ok((state, messages))
}

fn read_consumers(
    reader: &mut Reader,
    root: &Path,
    name: &str,
    limits: Limits,
    last_sequence: u64,
) -> Result<BTreeMap<String, Consumer>> {
    let obs = root.join("obs");
    let mut consumers = BTreeMap::new();
    for (c, is_dir) in reader.list(&obs, limits.max_consumers)? {
        if !is_dir {
            return Err(Error::Unsupported("unexpected consumer file"));
        }
        valid_name(&c)?;
        let d = obs.join(&c);
        let files = reader.list(&d, 8)?;
        allow(
            &files,
            &[("meta.inf", false), ("meta.sum", false), ("o.dat", false)],
        )?;
        let (m, ct) = metadata(reader, &d, format::key(&format!("{name}/{c}")))?;
        if m.get("Name").and_then(Value::as_str) != Some(&c)
            || m.get("name")
                .and_then(Value::as_str)
                .is_some_and(|s| s != c)
            || !off(&m, "mem_storage")
            || !off(&m, "memory_storage")
            || m.get("num_replicas").and_then(Value::as_u64).unwrap_or(0) > 1
        {
            return Err(Error::Unsupported(
                "consumer configuration outside local file-store subset",
            ));
        }
        let mut bytes = Vec::new();
        if files.iter().any(|(f, _)| f == "o.dat") {
            bytes = reader.read(&d.join("o.dat"), 16 * 1024 * 1024)?;
        }
        let (ack_floor, delivered, pending, redelivered) =
            format::consumer(&bytes, limits.max_records, last_sequence)?;
        consumers.insert(
            c,
            Consumer {
                created: ct,
                metadata: m,
                delivered,
                ack_floor,
                pending,
                redelivered,
            },
        );
    }
    Ok(consumers)
}

fn off(v: &Value, key: &str) -> bool {
    match v.get(key) {
        None | Some(Value::Null) | Some(Value::Bool(false)) => true,
        Some(Value::Number(n)) => n.as_i64() == Some(0),
        _ => false,
    }
}
fn empty_list(v: &Value, key: &str) -> bool {
    match v.get(key) {
        None | Some(Value::Null) => true,
        Some(Value::Array(a)) => a.is_empty(),
        _ => false,
    }
}
pub(crate) fn valid_name(s: &str) -> Result<()> {
    if s.is_empty()
        || s.len() > 255
        || s == "."
        || s.bytes().any(|b| {
            b.is_ascii_control()
                || b.is_ascii_whitespace()
                || matches!(b, b'.' | b'*' | b'>' | b'/' | b'\\')
        })
    {
        return Err(Error::Unsupported(
            "invalid stream or consumer directory name",
        ));
    }
    Ok(())
}

fn allow(entries: &[(String, bool)], supported: &[(&str, bool)]) -> Result<()> {
    if entries
        .iter()
        .any(|(n, d)| !supported.contains(&(n.as_str(), *d)))
    {
        return Err(Error::Unsupported(
            "extra, staged or encrypted metadata file",
        ));
    }
    Ok(())
}
pub(crate) fn read_metadata(reader: &mut Reader, dir: &Path, key: highway::Key) -> Result<Vec<u8>> {
    let json = reader.read(&dir.join("meta.inf"), 4 * 1024 * 1024)?;
    let sum = reader.read(&dir.join("meta.sum"), 16)?;
    format::metadata_checksum(key, &json, &sum)?;
    Ok(json)
}

fn metadata(reader: &mut Reader, dir: &Path, key: highway::Key) -> Result<(Value, String)> {
    let json = read_metadata(reader, dir, key)?;
    let data: Value = serde_json::from_slice(&json)?;
    let created = data
        .get("Created")
        .and_then(Value::as_str)
        .filter(|s| s.len() >= 20 && s.ends_with('Z'))
        .ok_or(Error::Invalid("expected UTC metadata creation timestamp"))?
        .to_owned();
    Ok((data, created))
}
