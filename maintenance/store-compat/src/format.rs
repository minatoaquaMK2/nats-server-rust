// Copyright The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: pinned bounded native parser; see NOTICE.

use crate::{Error, Pending, Result, SequencePair};
use highway::{HighwayHash, Key, PortableHash};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const MAX_SEQUENCE: u64 = (1 << 62) - 1;
pub(crate) const RECORD_OVERHEAD: usize = 30;
const MAX_RECORD: usize = 32 * 1024 * 1024;

pub(crate) fn key(name: &str) -> Key {
    let bytes = Sha256::digest(name.as_bytes());
    let mut key = [0u64; 4];
    for (i, b) in bytes.chunks_exact(8).enumerate() {
        key[i] = u64::from_le_bytes(b.try_into().expect("fixed SHA-256 chunks"));
    }
    Key(key)
}
pub(crate) fn hash(key: Key, parts: &[&[u8]]) -> [u8; 8] {
    let mut hh = PortableHash::new(key);
    for p in parts {
        hh.append(p);
    }
    hh.finalize64().to_le_bytes()
}
pub(crate) fn metadata_checksum(key: Key, json: &[u8], sum: &[u8]) -> Result<()> {
    let expected = hash(key, &[json]);
    let mut lower = [0u8; 16];
    let chars = b"0123456789abcdef";
    for (i, b) in expected.into_iter().enumerate() {
        lower[2 * i] = chars[(b >> 4) as usize];
        lower[2 * i + 1] = chars[(b & 15) as usize];
    }
    if lower != sum {
        return Err(Error::Invalid("metadata checksum mismatch"));
    }
    Ok(())
}

struct Bytes<'a> {
    left: &'a [u8],
}
impl<'a> Bytes<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let p = self
            .left
            .get(..n)
            .ok_or(Error::Invalid("truncated record or index"))?;
        self.left = &self.left[n..];
        Ok(p)
    }
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        self.take(N)?
            .try_into()
            .map_err(|_| Error::Invalid("wrong fixed field length"))
    }
    fn uvar(&mut self) -> Result<u64> {
        let mut out = 0;
        for i in 0..10 {
            let [b] = self.fixed::<1>()?;
            if i == 9 && b > 1 {
                return Err(Error::Invalid("varint overflow"));
            }
            out |= u64::from(b & 0x7f) << (7 * i);
            if b < 128 {
                if i != 0 && b == 0 {
                    return Err(Error::Invalid("noncanonical varint"));
                }
                return Ok(out);
            }
        }
        Err(Error::Invalid("varint overflow"))
    }
    fn ivar(&mut self) -> Result<i64> {
        let n = self.uvar()?;
        Ok(((n >> 1) as i64) ^ (-(n as i64 & 1)))
    }
    fn bounded(&mut self, max: usize, min_record: usize, label: &'static str) -> Result<usize> {
        count(self.uvar()?, max, self.left.len(), min_record, label)
    }
    fn done(self) -> Result<()> {
        if self.left.is_empty() {
            Ok(())
        } else {
            Err(Error::Invalid("unrecognized trailing bytes"))
        }
    }
}
fn count(
    n: u64,
    max: usize,
    remaining: usize,
    min_record: usize,
    label: &'static str,
) -> Result<usize> {
    if n > max as u64 {
        return Err(Error::Limit(label));
    }
    if n > (remaining / min_record) as u64 {
        return Err(Error::Invalid("count exceeds remaining bytes"));
    }
    Ok(n as usize)
}
fn seq(n: u64, ceiling: u64) -> Result<u64> {
    if n > ceiling {
        return Err(Error::Invalid("sequence exceeds supported on-disk range"));
    }
    Ok(n)
}
fn blk(n: u64) -> Result<u32> {
    match u32::try_from(n) {
        Ok(n @ 1..=u32::MAX) => Ok(n),
        _ => Err(Error::Invalid("invalid block ID")),
    }
}
pub(crate) fn valid_subject(bytes: &[u8]) -> Result<&str> {
    let s =
        std::str::from_utf8(bytes).map_err(|_| Error::Unsupported("non-UTF-8 message subject"))?;
    if bytes
        .iter()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
        || s.split('.').any(|p| p.is_empty() || p == "*" || p == ">")
    {
        return Err(Error::Invalid("invalid literal message subject"));
    }
    Ok(s)
}
fn plus_i64(a: i64, b: i64) -> Result<i64> {
    a.checked_add(b).ok_or(Error::Invalid("timestamp overflow"))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SubjectStats {
    pub total: u64,
    pub first: u32,
    pub last: u32,
}
#[derive(Debug)]
pub(crate) struct BlockIndex {
    pub id: u32,
    pub bytes: u64,
    pub first: u64,
    pub first_ts: i64,
    pub last: u64,
    pub last_ts: i64,
    pub deleted: BTreeSet<u64>,
}
#[derive(Debug)]
pub(crate) struct Index {
    pub count: u64,
    pub bytes: u64,
    pub first: u64,
    pub first_ts: i64,
    pub last: u64,
    pub last_ts: i64,
    pub subjects: BTreeMap<String, SubjectStats>,
    pub blocks: Vec<BlockIndex>,
    pub hash: [u8; 8],
}
pub(crate) fn index(data: &[u8], key: Key, max_items: usize, max_blocks: usize) -> Result<Index> {
    let split = data
        .len()
        .checked_sub(8)
        .ok_or(Error::Invalid("truncated stream index checksum"))?;
    let (prefix, checksum) = data.split_at(split);
    if hash(key, &[prefix]) != checksum {
        return Err(Error::Invalid("stream index checksum mismatch"));
    }
    let mut b = Bytes { left: prefix };
    if b.fixed::<2>()? != [11, 4] {
        return Err(Error::Unsupported(
            "only stream index version 4 is admitted",
        ));
    }
    let items = b.uvar()?;
    if items > max_items as u64 {
        return Err(Error::Limit("indexed messages"));
    }
    let bytes = b.uvar()?;
    let first = seq(b.uvar()?, MAX_SEQUENCE + 1)?;
    let first_ts = b.ivar()?;
    let last = seq(b.uvar()?, MAX_SEQUENCE)?;
    let last_ts = b.ivar()?;
    let valid_extent = if items == 0 {
        // A pristine Go stream can start at 0 or 1. A purged stream retains
        // its high-water mark and starts immediately after it.
        first_ts == 0 && (first == last + 1 || last == 0 && first == 0)
    } else {
        first != 0 && first <= last
    };
    if !valid_extent || last == 0 && last_ts != 0 {
        return Err(Error::Invalid("inconsistent stream sequence extent"));
    }
    let mut subjects = BTreeMap::new();
    for _ in 0..b.bounded(max_items, 4, "indexed subjects")? {
        let len = b.bounded(u16::MAX as usize, 1, "subject length")?;
        let subject = valid_subject(b.take(len)?)?;
        let total = b.uvar()?;
        let fst = blk(b.uvar()?)?;
        let lst = blk(b.uvar()?)?;
        if total == 0
            || total > items
            || fst > lst
            || subjects
                .insert(
                    subject.to_owned(),
                    SubjectStats {
                        total,
                        first: fst,
                        last: lst,
                    },
                )
                .is_some()
        {
            return Err(Error::Invalid("invalid or duplicate subject index entry"));
        }
    }
    let mut blocks = Vec::new();
    let mut seen = 0;
    let mut prev_last = 0;
    let mut deletions_left = max_items;
    for _ in 0..b.bounded(max_blocks, 9, "indexed blocks")? {
        let id = blk(b.uvar()?)?;
        let nbytes = b.uvar()?;
        let bfirst = seq(b.uvar()?, MAX_SEQUENCE + 1)?;
        let fts = plus_i64(first_ts, b.ivar()?)?;
        let blast = seq(b.uvar()?, MAX_SEQUENCE)?;
        let lts = plus_i64(first_ts, b.ivar()?)?;
        let ndeleted = b.uvar()?;
        if b.uvar()? != 0 || b.uvar()? != 0 {
            return Err(Error::Unsupported("indexed TTL or scheduled messages"));
        }
        if id <= seen
            || bfirst == 0
            || bfirst > blast + 1
            || blast > last
            || bfirst <= prev_last && bfirst <= blast
        {
            return Err(Error::Invalid(
                "unordered or inconsistent block index extent",
            ));
        }
        seen = id;
        prev_last = prev_last.max(blast);
        if ndeleted > deletions_left as u64 {
            return Err(Error::Limit("indexed deletion set"));
        }
        let ndeleted = ndeleted as usize;
        let deleted = if ndeleted > 0 {
            deletion_set(&mut b, bfirst, blast, ndeleted)?
        } else {
            BTreeSet::new()
        };
        if ndeleted as u64 > blast + 1 - bfirst {
            return Err(Error::Invalid("deletion count exceeds block extent"));
        }
        deletions_left -= ndeleted;
        blocks.push(BlockIndex {
            id,
            bytes: nbytes,
            first: bfirst,
            first_ts: fts,
            last: blast,
            last_ts: lts,
            deleted,
        });
    }
    let last_block = blk(b.uvar()?)?;
    let h = b.fixed::<8>()?;
    b.done()?;
    if seen != last_block {
        return Err(Error::Invalid("last block does not match index trailer"));
    }
    // Go's recoverFullState counts populated blocks and the last block.
    // An empty, earlier block can be retained solely for its tombstones.
    let high_water = blocks
        .iter()
        .filter(|block| block.bytes != 0 || block.id == last_block)
        .max_by_key(|block| block.last);
    // The tail can have been deleted. Check its indexed timestamp without
    // substituting the time or sequence of the last retained message.
    if high_water.map(|block| (block.last, block.last_ts)) != Some((last, last_ts)) {
        return Err(Error::Invalid(
            "stream high-water mark disagrees with blocks",
        ));
    }
    Ok(Index {
        count: items,
        bytes,
        first,
        first_ts,
        last,
        last_ts,
        subjects,
        blocks,
        hash: h,
    })
}

fn deletion_set(
    b: &mut Bytes<'_>,
    first: u64,
    last: u64,
    expected: usize,
) -> Result<BTreeSet<u64>> {
    if b.fixed::<2>()? != [22, 2] {
        return Err(Error::Unsupported(
            "only AVL deletion-set version 2 is admitted",
        ));
    }
    const WORDS: usize = 32;
    const NODE_SIZE: usize = (WORDS + 1) * 8 + 2;
    const SPAN: u64 = (WORDS as u64) * 64;
    let nodes = u32::from_le_bytes(b.fixed::<4>()?) as usize;
    let size = u32::from_le_bytes(b.fixed::<4>()?) as usize;
    if size != expected || nodes == 0 || nodes > expected || nodes > b.left.len() / NODE_SIZE {
        return Err(Error::Invalid("invalid deletion-set dimensions"));
    }
    let mut bases = BTreeSet::new();
    let mut result = BTreeSet::new();
    for _ in 0..nodes {
        let base = u64::from_le_bytes(b.fixed::<8>()?);
        if base % SPAN != 0 || base > MAX_SEQUENCE || !bases.insert(base) {
            return Err(Error::Invalid("invalid or repeated deletion bitmap base"));
        }
        let mut seen_bit = false;
        for w in 0..WORDS {
            let mut bits = u64::from_le_bytes(b.fixed::<8>()?);
            while bits != 0 {
                seen_bit = true;
                let n = base + w as u64 * 64 + u64::from(bits.trailing_zeros());
                if n < first || n > last || result.len() >= expected || !result.insert(n) {
                    return Err(Error::Invalid(
                        "deletion outside indexed block or duplicate",
                    ));
                }
                bits &= bits - 1;
            }
        }
        let height = u16::from_le_bytes(b.fixed::<2>()?);
        if !seen_bit || height == 0 || height > 32 {
            return Err(Error::Invalid("invalid deletion bitmap node"));
        }
    }
    if result.len() != expected {
        return Err(Error::Invalid("wrong deletion-set cardinality"));
    }
    Ok(result)
}

pub(crate) enum Kind<'a> {
    Message {
        subject: &'a str,
        headers: &'a [u8],
        payload: &'a [u8],
    },
    Erased,
    Tombstone,
}
pub(crate) struct Record<'a> {
    pub sequence: u64,
    pub ts: i64,
    pub bytes: usize,
    pub checksum: [u8; 8],
    pub kind: Kind<'a>,
}
pub(crate) struct Block<'a> {
    bytes: Bytes<'a>,
    key: Key,
}
impl<'a> Block<'a> {
    pub fn new(data: &'a [u8], key: Key) -> Result<Self> {
        if data.starts_with(b"cmp\x01") {
            return Err(Error::Unsupported("compressed message block"));
        }
        Ok(Self {
            bytes: Bytes { left: data },
            key,
        })
    }
    pub fn next(&mut self) -> Result<Option<Record<'a>>> {
        if self.bytes.left.is_empty() {
            return Ok(None);
        }
        let prefix = self
            .bytes
            .left
            .get(..4)
            .ok_or(Error::Invalid("truncated record size"))?;
        let raw_len = u32::from_le_bytes(prefix.try_into().expect("fixed length prefix"));
        let with_headers = (raw_len >> 31) != 0;
        let len = (raw_len & 0x7fff_ffff) as usize;
        if !(RECORD_OVERHEAD..=MAX_RECORD).contains(&len) {
            return Err(Error::Invalid("record length outside bounds"));
        }
        let mut b = Bytes {
            left: self.bytes.take(len)?,
        };
        b.take(4)?;
        let time_and_seq = b.take(16)?;
        let mut h = Bytes { left: time_and_seq };
        let raw_seq = u64::from_le_bytes(h.fixed::<8>()?);
        let ts = i64::from_le_bytes(h.fixed::<8>()?);
        let sequence = raw_seq & MAX_SEQUENCE;
        let erased = (raw_seq >> 63) != 0;
        let tombstone = (raw_seq & (1 << 62)) != 0;
        if sequence == 0 || (erased && tombstone) {
            return Err(Error::Invalid("invalid message sequence flags"));
        }
        let subject_len = u16::from_le_bytes(b.fixed::<2>()?) as usize;
        let subject = b.take(subject_len)?;
        let header_len = if with_headers {
            u32::from_le_bytes(b.fixed::<4>()?) as usize
        } else {
            0
        };
        let body_len = b
            .left
            .len()
            .checked_sub(8)
            .ok_or(Error::Invalid("truncated message checksum"))?;
        let body = b.take(body_len)?;
        let checksum = b.fixed::<8>()?;
        b.done()?;
        if hash(self.key, &[time_and_seq, subject, body]) != checksum {
            return Err(Error::Invalid("message record checksum mismatch"));
        }
        let kind = if erased || tombstone {
            if subject_len != 0 || with_headers || (tombstone && body_len != 0) {
                return Err(Error::Invalid("bad deleted-record framing"));
            }
            if erased {
                Kind::Erased
            } else {
                Kind::Tombstone
            }
        } else {
            let headers = body
                .get(..header_len)
                .ok_or(Error::Invalid("header length exceeds record"))?;
            if with_headers
                && (!headers.starts_with(b"NATS/1.0\r\n")
                    || headers.windows(4).position(|w| w == b"\r\n\r\n")
                        != headers.len().checked_sub(4))
            {
                return Err(Error::Unsupported(
                    "nonstandard NATS message header framing",
                ));
            }
            Kind::Message {
                subject: valid_subject(subject)?,
                headers,
                payload: &body[header_len..],
            }
        };
        Ok(Some(Record {
            sequence,
            ts,
            bytes: len,
            checksum,
            kind,
        }))
    }
}

pub(crate) type ConsumerData = (
    SequencePair,
    SequencePair,
    BTreeMap<u64, Pending>,
    BTreeMap<u64, u64>,
);
pub(crate) fn consumer(data: &[u8], max_records: usize, last_stream: u64) -> Result<ConsumerData> {
    if data.is_empty() {
        return Ok(Default::default());
    }
    let mut b = Bytes { left: data };
    if b.fixed::<2>()? != [22, 2] {
        return Err(Error::Unsupported(
            "only consumer state version 2 is admitted",
        ));
    }
    let floor = SequencePair {
        consumer: b.uvar()?,
        stream: seq(b.uvar()?, last_stream)?,
    };
    let delivered = SequencePair {
        consumer: b.uvar()?,
        stream: seq(b.uvar()?, last_stream)?,
    };
    if floor.consumer > delivered.consumer || floor.stream > delivered.stream {
        return Err(Error::Invalid("consumer ACK floor exceeds delivers"));
    }
    let mut pending = BTreeMap::new();
    let np = b.bounded(max_records, 3, "consumer pending entries")?;
    if np != 0 {
        let base = b.ivar()?;
        for _ in 0..np {
            let ds = b.uvar()?;
            let dc = b.uvar()?;
            let delta = b.ivar()?;
            let stream = seq(
                floor
                    .stream
                    .checked_add(ds)
                    .ok_or(Error::Invalid("pending stream sequence overflow"))?,
                delivered.stream,
            )?;
            // A repeated delivery can have an original consumer sequence BELOW
            // the current ACK floor; upstream encodes that offset modulo 2^64.
            let cseq = floor.consumer.wrapping_add(dc);
            let timestamp = base
                .checked_sub(delta)
                .and_then(|x| x.checked_mul(1_000_000_000))
                .ok_or(Error::Invalid("pending timestamp overflow"))?;
            if ds == 0
                || cseq == 0
                || cseq > delivered.consumer
                || pending
                    .insert(
                        stream,
                        Pending {
                            consumer_sequence: cseq,
                            timestamp_nanoseconds: timestamp,
                        },
                    )
                    .is_some()
            {
                return Err(Error::Invalid("invalid or duplicate pending entry"));
            }
        }
    }
    let mut redelivered = BTreeMap::new();
    for _ in 0..b.bounded(
        max_records.saturating_sub(np),
        2,
        "consumer redelivery entries",
    )? {
        let ds = b.uvar()?;
        let count = b.uvar()?;
        let stream = seq(
            floor
                .stream
                .checked_add(ds)
                .ok_or(Error::Invalid("redelivered sequence overflow"))?,
            delivered.stream,
        )?;
        if ds == 0 || count == 0 || redelivered.insert(stream, count).is_some() {
            return Err(Error::Invalid("invalid or duplicate redelivery entry"));
        }
    }
    b.done()?;
    Ok((floor, delivered, pending, redelivered))
}

#[cfg(test)]
mod tests;
