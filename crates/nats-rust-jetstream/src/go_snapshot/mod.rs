// SPDX-License-Identifier: Apache-2.0
//! Public Go v2.15.4 NATSARC1 interop. No Go FileStore layout, tar extraction,
//! external binary, paths from the input, or peer protocols are involved.
mod s2;

use super::{config, subject, Consumer, Record, Store, Stream, Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Seek, SeekFrom};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

const MAGIC: &[u8] = b"NATSARC1";
const MAX_RAW: usize = 16 * 1024 * 1024;
const MAX_STREAM: u64 = 8 * 1024 * 1024;
const MAX_MESSAGES: usize = 65_536;
const MAX_STATE: usize = 128 * 1024;
const MAX_MESSAGE: usize = 1024 * 1024;
const MAX_GO_CONSUMERS: usize = 64;
pub(crate) const MAX_GO_PENDING: usize = 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GoSequencePair {
    #[serde(rename = "consumer_seq")]
    pub(crate) consumer: u64,
    #[serde(rename = "stream_seq")]
    pub(crate) stream: u64,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GoPending {
    #[serde(rename = "Sequence")]
    pub(crate) sequence: u64,
    #[serde(rename = "Timestamp")]
    pub(crate) timestamp: i64,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GoConsumerState {
    pub(crate) delivered: GoSequencePair,
    pub(crate) ack_floor: GoSequencePair,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) pending: BTreeMap<u64, GoPending>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) redelivered: BTreeMap<u64, u64>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GoConsumer {
    config: Value,
    state: GoConsumerState,
}

fn invalid() -> io::Error {
    s2::invalid()
}

pub(crate) fn profile(c: &Value) -> bool {
    c["storage"] == "file"
        && c["retention"] == "limits"
        && c["max_age"] == 0
        && c["num_replicas"] == 1
        && c["compression"] == "none"
        && c["allow_msg_ttl"] == false
        && c["mirror"].is_null()
        && c["subject_transform"].is_null()
}

pub(crate) fn supports(s: &Stream) -> bool {
    profile(&s.config)
        && s.consumers.len() <= MAX_GO_CONSUMERS
        && s.consumers.values().all(|c| c.go_state(s).is_some())
        && !s.messages.is_empty()
        && s.messages.len() <= MAX_MESSAGES
        && s.bytes() <= MAX_STREAM
        && s.messages.values().all(|m| {
            m.ttl == 0
                && m.time > 0
                && m.time <= i64::MAX as u64
                && m.headers.len() + m.data.len() <= MAX_MESSAGE
                && !has_ttl(&m.headers)
        })
}

fn has_ttl(h: &[u8]) -> bool {
    header(h, "Nats-TTL").is_some()
}

fn header<'a>(headers: &'a [u8], key: &str) -> Option<&'a [u8]> {
    headers.split(|&b| b == b'\n').find_map(|line| {
        let at = line.iter().position(|&b| b == b':')?;
        if line[..at].eq_ignore_ascii_case(key.as_bytes()) {
            Some(line[at + 1..].trim_ascii())
        } else {
            None
        }
    })
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> io::Result<&'a [u8]> {
    let (v, rest) = src.split_at_checked(n).ok_or_else(invalid)?;
    *src = rest;
    Ok(v)
}
fn uvar(src: &mut &[u8]) -> io::Result<u64> {
    let mut n = 0;
    for i in 0..10 {
        let b = take(src, 1)?[0];
        if i == 9 && b > 1 {
            return Err(invalid());
        }
        n |= u64::from(b & 127) << (i * 7);
        if b < 128 {
            return Ok(n);
        }
    }
    Err(invalid())
}
fn var(src: &mut &[u8]) -> io::Result<i64> {
    let encoded = uvar(src)?;
    let magnitude = (encoded >> 1) as i64;
    Ok(if encoded & 1 == 0 {
        magnitude
    } else {
        !magnitude
    })
}
fn put_uvar(mut n: u64, o: &mut Vec<u8>) {
    while n >= 128 {
        o.push((n as u8 & 127) | 128);
        n >>= 7;
    }
    o.push(n as u8);
}
fn put_var(n: i64, o: &mut Vec<u8>) {
    put_uvar(((n as u64) << 1) ^ ((n >> 63) as u64), o)
}

struct Entry<'a> {
    name: &'a str,
    ts: i64,
    seq: u64,
    headers: &'a [u8],
    payload: &'a [u8],
}
fn next<'a>(src: &mut &'a [u8]) -> io::Result<Entry<'a>> {
    let name = uvar(src)?;
    let ts = var(src)?;
    let seq = uvar(src)?;
    let headers = uvar(src)?;
    let payload = uvar(src)?;
    if name > 1024
        || headers
            .checked_add(payload)
            .is_none_or(|n| n > MAX_MESSAGE as u64)
    {
        return Err(invalid());
    }
    let name = std::str::from_utf8(take(src, name as usize)?).map_err(|_| invalid())?;
    Ok(Entry {
        name,
        ts,
        seq,
        headers: take(src, headers as usize)?,
        payload: take(src, payload as usize)?,
    })
}
fn element(e: Entry<'_>, out: &mut Vec<u8>) -> io::Result<()> {
    let size = e.name.len() + e.headers.len() + e.payload.len();
    if out.len().checked_add(size + 50).is_none_or(|n| n > MAX_RAW) {
        return Err(invalid());
    }
    put_uvar(e.name.len() as u64, out);
    put_var(e.ts, out);
    put_uvar(e.seq, out);
    put_uvar(e.headers.len() as u64, out);
    put_uvar(e.payload.len() as u64, out);
    out.extend_from_slice(e.name.as_bytes());
    out.extend_from_slice(e.headers);
    out.extend_from_slice(e.payload);
    Ok(())
}
fn timestamp(v: &Value) -> io::Result<u64> {
    let raw = v.as_str().ok_or_else(invalid)?;
    let ns = OffsetDateTime::parse(raw, &Rfc3339)
        .map_err(|_| invalid())?
        .unix_timestamp_nanos();
    u64::try_from(ns).map_err(|_| invalid())
}

pub(crate) fn read(config: Value, file: &mut File, len: u64) -> io::Result<Stream> {
    if !profile(&config) {
        return Err(invalid());
    }
    file.seek(SeekFrom::Start(0))?;
    let all = s2::decode(file, len as usize, MAX_RAW)?;
    let mut src = all.strip_prefix(MAGIC).ok_or_else(invalid)?;
    let state = next(&mut src)?;
    if state.seq != 0
        || state.ts < 0
        || !state.headers.is_empty()
        || state.name != "state.json"
        || state.payload.len() > MAX_STATE
    {
        return Err(invalid());
    }
    let st: Value = serde_json::from_slice(state.payload).map_err(|_| invalid())?;
    let count = st["messages"].as_u64().ok_or_else(invalid)?;
    let first = st["first_seq"].as_u64().ok_or_else(invalid)?;
    let last = st["last_seq"].as_u64().ok_or_else(invalid)?;
    let bytes = st["bytes"].as_u64().ok_or_else(invalid)?;
    let consumers = st["consumer_count"].as_u64().ok_or_else(invalid)?;
    if consumers > MAX_GO_CONSUMERS as u64
        || count == 0
        || count > MAX_MESSAGES as u64
        || first == 0
        || last < first
        || last == u64::MAX
        || count > last - first + 1
        || bytes > MAX_STREAM
    {
        return Err(invalid());
    }
    let last_time = timestamp(&st["last_ts"])?;
    let mut stream = Stream::new(config, super::now());
    stream.seq = last;
    stream.last_time = last_time;
    let mut archived_consumers = BTreeMap::new();
    for _ in 0..consumers {
        let e = next(&mut src)?;
        let durable = e.name.strip_prefix("consumers/").ok_or_else(invalid)?;
        if e.seq != 0
            || e.ts <= 0
            || !e.headers.is_empty()
            || e.payload.len() > MAX_STATE
            || !subject::valid_name(durable)
        {
            return Err(invalid());
        }
        let GoConsumer { config, state } =
            serde_json::from_slice(e.payload).map_err(|_| invalid())?;
        if config["durable_name"] != durable
            || config["name"] != durable
            || archived_consumers
                .insert(durable, (config, state))
                .is_some()
        {
            return Err(invalid());
        }
    }
    let mut prev = first - 1;
    loop {
        let e = next(&mut src)?;
        if e.seq == 0 {
            if !e.name.is_empty()
                || e.ts != 0
                || !e.headers.is_empty()
                || !e.payload.is_empty()
                || !src.is_empty()
            {
                return Err(invalid());
            }
            break;
        }
        if e.seq <= prev
            || e.seq > last
            || e.ts <= 0
            || !subject::valid(e.name)
            || e.name.contains(['*', '>'])
            || has_ttl(e.headers)
            || stream.messages.len() >= count as usize
            || !stream.matches(e.name)
        {
            return Err(invalid());
        }
        let time = e.ts as u64;
        if let Some(id) = header(e.headers, "Nats-Msg-Id")
            .and_then(|id| std::str::from_utf8(id).ok())
            .filter(|id| !id.is_empty())
        {
            stream.dedup.insert(id.into(), (e.seq, time));
            stream.last_id = id.into();
        }
        stream.messages.insert(
            e.seq,
            Record {
                subject: e.name.into(),
                time,
                ttl: 0,
                headers: e.headers.to_vec(),
                data: e.payload.to_vec(),
            },
        );
        prev = e.seq;
    }
    for (name, (cfg, state)) in archived_consumers {
        let cfg = config::consumer(name, &cfg).map_err(|_| invalid())?;
        let consumer =
            Consumer::from_go_state(cfg, state, &stream, super::now()).ok_or_else(invalid)?;
        stream.consumers.insert(name.into(), consumer);
    }
    if stream.messages.len() != count as usize
        || stream.bytes() != bytes
        || stream.first() != first
        || stream.messages.values().next().map(|r| r.time) != Some(timestamp(&st["first_ts"])?)
        || !supports(&stream)
    {
        return Err(invalid());
    }
    Ok(stream)
}

pub(crate) fn write(s: &Stream, store: &Store) -> io::Result<(File, u64)> {
    if !supports(s) {
        return Err(invalid());
    }
    let now = super::now();
    let mut raw = MAGIC.to_vec();
    let state = serde_json::to_vec(&s.info(now)["state"]).map_err(|_| invalid())?;
    element(
        Entry {
            name: "state.json",
            ts: now as i64,
            seq: 0,
            headers: &[],
            payload: &state,
        },
        &mut raw,
    )?;
    for (name, c) in &s.consumers {
        let state = c.go_state(s).ok_or_else(invalid)?;
        let name = format!("consumers/{name}");
        let body = serde_json::to_vec(&GoConsumer {
            config: c.config.clone(),
            state,
        })
        .map_err(|_| invalid())?;
        if body.len() > MAX_STATE {
            return Err(invalid());
        }
        element(
            Entry {
                name: &name,
                ts: now as i64,
                seq: 0,
                headers: &[],
                payload: &body,
            },
            &mut raw,
        )?;
    }
    for (&seq, m) in &s.messages {
        element(
            Entry {
                name: &m.subject,
                ts: m.time as i64,
                seq,
                headers: &m.headers,
                payload: &m.data,
            },
            &mut raw,
        )?;
    }
    element(
        Entry {
            name: "",
            ts: 0,
            seq: 0,
            headers: &[],
            payload: &[],
        },
        &mut raw,
    )?;
    let mut out = store.scratch()?;
    let len = s2::write_plain(&raw, &mut out)?;
    out.seek(SeekFrom::Start(0))?;
    Ok((out, len))
}
