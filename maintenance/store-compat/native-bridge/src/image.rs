// SPDX-License-Identifier: Apache-2.0
//! Explicit adapter for the native-rust-jetstream-1 private on-disk shape
//! at native server checkpoint 720710381081f18a58d8c8b594b9e0c7506bdb4f.
//! Do not use as a general JetStream compatibility layer.

use crate::{bad, unix_ns, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use nats_store_compat::{
    Consumer, ImportedStream, Message, Pending, SequencePair, SequenceRange, StreamState,
    SNAPSHOT_FORMAT, UPSTREAM_REVISION,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

pub(crate) const NATIVE_FORMAT: &str = "native-rust-jetstream-1";
const MAX_SEQ: u64 = (1 << 62) - 1;
const PRECISION: u64 = 1_000_000_000;

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Image {
    pub format: String,
    pub state: State,
}
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct State {
    pub streams: BTreeMap<String, NativeStream>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeStream {
    pub config: Value,
    pub created: u64,
    pub seq: u64,
    pub last_time: u64,
    pub messages: BTreeMap<u64, NativeRecord>,
    pub consumers: BTreeMap<String, NativeConsumer>,
    pub dedup: BTreeMap<String, (u64, u64)>,
    pub last_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeRecord {
    subject: String,
    time: u64,
    #[serde(default)]
    ttl: u64,
    headers: String,
    data: String,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeConsumer {
    pub config: Value,
    created: u64,
    cursor: u64,
    delivery: u64,
    floor: u64,
    stream_floor: u64,
    last_seen: u64,
    last_delivery: u64,
    last_ack: u64,
    skips: BTreeSet<u64>,
    pending: BTreeMap<u64, NativePending>,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NativePending {
    first_delivery: u64,
    deliveries: u64,
    deadline: u64,
}

fn create_time(s: &str) -> Result<u64> {
    let i = OffsetDateTime::parse(s, &Rfc3339)?.unix_timestamp_nanos();
    if !(1..=i64::MAX as i128).contains(&i) {
        return Err(bad(
            "creation time outside positive Go/Rust interoperable range",
        ));
    }
    Ok(i as u64)
}
fn format_time(t: u64) -> Result<String> {
    if t == 0 || t > i64::MAX as u64 {
        return Err(bad(
            "timestamp outside positive Go/Rust interoperable range",
        ));
    }
    Ok(OffsetDateTime::from_unix_timestamp_nanos(t as i128)?.format(&Rfc3339)?)
}
fn ns(i: i64) -> Result<u64> {
    u64::try_from(i).map_err(|_| bad("negative nanosecond timestamp"))
}
fn go_ns(i: u64) -> Result<i64> {
    i64::try_from(i).map_err(|_| bad("Go nanosecond time is out of range"))
}
fn index_time(i: u64) -> Result<Option<i64>> {
    if i == 0 {
        Ok(None)
    } else {
        Ok(Some(go_ns(i)?))
    }
}
fn limited(v: &Value, k: &str) -> bool {
    matches!(
        v.get(k),
        None | Some(Value::Null) | Some(Value::Bool(false))
    ) || v.get(k).and_then(Value::as_i64) == Some(0)
}
fn bool_is_false(v: &Value, k: &str) -> bool {
    matches!(v.get(k), None | Some(Value::Bool(false)))
}
fn stream_boundary(v: &Value) -> Result<()> {
    if v["retention"] != "limits"
        || v["storage"] != "file"
        || v["compression"] != "none"
        || v["num_replicas"] != 1
        || v["max_age"] != 0
        || !limited(v, "mirror")
        || !limited(v, "subject_transform")
        || !bool_is_false(v, "allow_msg_ttl")
        || !bool_is_false(v, "no_ack")
    {
        return Err(bad(
            "migration requires untransformed non-expiring limits-retention file stream",
        ));
    }
    Ok(())
}
fn consumer_boundary(v: &Value, name: &str) -> Result<u64> {
    if v["durable_name"] != name
        || v["name"] != name
        || v["ack_policy"] != "explicit"
        || v["deliver_policy"] != "all"
        || v["replay_policy"] != "instant"
        || v.get("deliver_subject").is_some()
        || v.get("filter_subject").is_some()
        || v.get("filter_subjects").is_some()
        || !limited(v, "inactive_threshold")
        || !limited(v, "flow_control")
        || !limited(v, "mem_storage")
        || v["max_deliver"] != -1
    {
        return Err(bad("migration requires durable unfiltered pull consumer, deliver-all, explicit ACK and no expiry/backoff"));
    }
    let ack_wait = v["ack_wait"]
        .as_u64()
        .filter(|n| (PRECISION..=i64::MAX as u64).contains(n))
        .ok_or_else(|| bad("ACK wait outside supported range"))?;
    Ok(ack_wait)
}
fn id(headers: &[u8]) -> Result<Option<&str>> {
    let mut id = None;
    for line in headers.split(|b| *b == b'\n') {
        let Some(i) = line.iter().position(|b| *b == b':') else {
            continue;
        };
        if line[..i].eq_ignore_ascii_case(b"Nats-Msg-Id") {
            let s = std::str::from_utf8(&line[i + 1..])?.trim();
            if s.is_empty() || id.replace(s).is_some() {
                return Err(bad("empty or ambiguous Nats-Msg-Id is not supported"));
            }
        }
    }
    Ok(id)
}
fn from_snapshot_go_config(v: &Value, consumer: bool) -> Result<Value> {
    let mut v = v.clone();
    let config = v
        .as_object_mut()
        .ok_or_else(|| bad("malformed Go configuration object"))?;
    config
        .remove("Created")
        .ok_or_else(|| bad("missing creation time"))?;
    if consumer && config.remove("Name") != config.get("name").cloned() {
        return Err(bad("consumer meta.Name differs from native config name"));
    }
    Ok(v)
}
pub(crate) fn stream_config(s: &ImportedStream) -> Result<Value> {
    let cfg = from_snapshot_go_config(&s.metadata, false)?;
    stream_boundary(&cfg)?;
    Ok(cfg)
}
pub(crate) fn consumer_config(name: &str, c: &Consumer) -> Result<Value> {
    let cfg = from_snapshot_go_config(&c.metadata, true)?;
    consumer_boundary(&cfg, name)?;
    Ok(cfg)
}
fn recovered_ids(
    messages: &[Message],
    now: u64,
    window: u64,
) -> Result<BTreeMap<String, (u64, u64)>> {
    let mut ids = BTreeMap::new();
    for m in messages {
        let t = ns(m.timestamp_nanoseconds)?;
        if let Some(id) = id(&m.headers)? {
            if t.saturating_add(window) > now {
                ids.insert(id.to_owned(), (m.sequence, t));
            }
        }
    }
    Ok(ids)
}
fn last_msg_id(m: &[Message], tail: u64) -> Result<String> {
    if let Some(m) = m.last().filter(|m| m.sequence == tail) {
        Ok(id(&m.headers)?.unwrap_or_default().to_owned())
    } else {
        Ok(String::new())
    }
}
pub(crate) fn apply(snapshot: ImportedStream, stream: &mut NativeStream) -> Result<()> {
    stream_boundary(&stream.config)?;
    if snapshot.state.last_sequence > MAX_SEQ
        || snapshot.state.live_bytes > 8 * 1024 * 1024
        || snapshot.messages.len() > 200_000
    {
        return Err(bad("Go stream exceeds tested migration bounds"));
    }
    stream.seq = snapshot.state.last_sequence;
    stream.created = create_time(&snapshot.created)?;
    stream.last_time = ns(snapshot
        .state
        .last_timestamp_nanoseconds
        .unwrap_or_default())?;
    let now = unix_ns()?;
    let window = stream.config["duplicate_window"]
        .as_u64()
        .ok_or_else(|| bad("missing dedup window"))?;
    stream.dedup = recovered_ids(&snapshot.messages, now, window)?;
    stream.last_id = last_msg_id(&snapshot.messages, stream.seq)?;
    for m in snapshot.messages {
        let r = NativeRecord {
            subject: m.subject,
            time: ns(m.timestamp_nanoseconds)?,
            ttl: 0,
            headers: STANDARD.encode(m.headers),
            data: STANDARD.encode(m.payload),
        };
        if r.time == 0 || stream.messages.insert(m.sequence, r).is_some() {
            return Err(bad("invalid or duplicate message in native staging"));
        }
    }
    for (name, c) in snapshot.consumers {
        let nc = stream
            .consumers
            .get_mut(&name)
            .ok_or_else(|| bad("missing canonical consumer"))?;
        let wait = consumer_boundary(&nc.config, &name)?;
        nc.created = create_time(&c.created)?;
        nc.last_seen = nc.created;
        nc.cursor = c.delivered.stream;
        nc.delivery = c.delivered.consumer;
        nc.floor = c.ack_floor.consumer;
        nc.stream_floor = c.ack_floor.stream;
        nc.last_delivery = 0;
        nc.last_ack = 0;
        for (&seq, p) in &c.pending {
            if !stream.messages.contains_key(&seq) || p.consumer_sequence <= nc.floor {
                return Err(bad(
                    "pending record is absent or outside interoperable ACK floor",
                ));
            }
            let deadline = ns(p.timestamp_nanoseconds)?
                .checked_add(wait)
                .ok_or_else(|| bad("ACK deadline overflow"))?;
            let retries = c.redelivered.get(&seq).copied().unwrap_or(0);
            let deliveries = retries
                .checked_add(1)
                .ok_or_else(|| bad("redelivery count overflow"))?;
            nc.pending.insert(
                seq,
                NativePending {
                    first_delivery: p.consumer_sequence,
                    deliveries,
                    deadline,
                },
            );
        }
        if c.redelivered.keys().any(|k| !c.pending.contains_key(k)) {
            return Err(bad("redelivered nonpending messages cannot migrate"));
        }
        validate_native_consumer(nc, stream.seq, &stream.messages)?;
    }
    if stream.messages.keys().next().copied().unwrap_or_else(|| {
        if stream.seq == 0 && stream.config["first_seq"] != 1 {
            0
        } else {
            stream.seq + 1
        }
    }) != snapshot.state.first_sequence
    {
        return Err(bad("first retained sequence mismatch"));
    }
    Ok(())
}
fn validate_native_consumer(
    c: &NativeConsumer,
    last: u64,
    msgs: &BTreeMap<u64, NativeRecord>,
) -> Result<()> {
    if !c.skips.is_empty()
        || c.cursor > last
        || c.stream_floor > c.cursor
        || c.floor > c.delivery
        || c.delivery > MAX_SEQ
        || c.pending.iter().any(|(seq, p)| {
            *seq <= c.stream_floor
                || *seq > c.cursor
                || !msgs.contains_key(seq)
                || p.first_delivery <= c.floor
                || p.first_delivery > c.delivery
                || p.deliveries == 0
                || p.deliveries > c.delivery
                || p.deadline == 0
        })
    {
        return Err(bad("consumer progress outside migratable ACK/cursor shape"));
    }
    Ok(())
}
fn meta_go(config: &Value, created: u64, name: Option<&str>) -> Result<(Value, String)> {
    let t = format_time(created)?;
    let mut m = config.clone();
    let fields = m
        .as_object_mut()
        .ok_or_else(|| bad("expected native configuration object"))?;
    fields.insert("Created".into(), json!(t));
    if let Some(name) = name {
        fields.insert("Name".into(), json!(name));
    }
    if let Some(meta) = fields.get_mut("metadata").and_then(Value::as_object_mut) {
        for (key, want) in [("_nats.ver", "2.15.4"), ("_nats.level", "5")] {
            if meta.get(key).and_then(Value::as_str) != Some(want) {
                return Err(bad("unexpected native metadata marker"));
            }
            meta.remove(key);
        }
    } else {
        return Err(bad("native config missing metadata"));
    }
    Ok((m, t))
}

impl Image {
    pub fn valid_format(&self) -> Result<()> {
        if self.format != NATIVE_FORMAT || self.state.streams.len() > 32 {
            return Err(bad(
                "unsupported native image version, or stream count exceeds limit",
            ));
        }
        Ok(())
    }
}
pub(crate) fn to_go(name: &str, s: NativeStream) -> Result<ImportedStream> {
    stream_boundary(&s.config)?;
    if s.config["name"] != name || s.seq > MAX_SEQ || s.messages.len() > 200_000 {
        return Err(bad("invalid native stream identity or sequence range"));
    }
    if s.consumers.len() > 4096 {
        return Err(bad("native consumer count exceeds migration limit"));
    }
    let first = s.messages.keys().next().copied().unwrap_or_else(|| {
        if s.seq == 0 && s.config["first_seq"] != 1 {
            0
        } else {
            s.seq + 1
        }
    });
    let (metadata, created) = meta_go(&s.config, s.created, None)?;
    let mut consumers = BTreeMap::new();
    for (name, c) in s.consumers {
        let wait = consumer_boundary(&c.config, &name)?;
        validate_native_consumer(&c, s.seq, &s.messages)?;
        let (metadata, created) = meta_go(&c.config, c.created, Some(&name))?;
        let mut pending = BTreeMap::new();
        let mut redelivered = BTreeMap::new();
        for (seq, p) in c.pending {
            let since = p
                .deadline
                .checked_sub(wait)
                .ok_or_else(|| bad("ACK deadline has no interoperable delivery base"))?;
            // Go o.dat stores whole seconds. Round down by at most 999,999,999 ns.
            let stored = go_ns(since)? / PRECISION as i64 * PRECISION as i64;
            pending.insert(
                seq,
                Pending {
                    consumer_sequence: p.first_delivery,
                    timestamp_nanoseconds: stored,
                },
            );
            if p.deliveries > 1 {
                redelivered.insert(seq, p.deliveries - 1);
            }
        }
        consumers.insert(
            name,
            Consumer {
                metadata,
                created,
                pending,
                redelivered,
                delivered: SequencePair {
                    stream: c.cursor,
                    consumer: c.delivery,
                },
                ack_floor: SequencePair {
                    stream: c.stream_floor,
                    consumer: c.floor,
                },
            },
        );
    }
    let mut messages = Vec::new();
    let mut stats = BTreeMap::<String, u64>::new();
    let mut bytes = 0;
    let mut deleted = Vec::new();
    let mut after = first;
    for (sequence, r) in s.messages {
        if sequence == 0 || sequence > s.seq || r.ttl != 0 || r.time == 0 {
            return Err(bad("invalid native message sequence, time or TTL"));
        }
        if after < sequence {
            deleted.push(SequenceRange {
                first: after,
                last: sequence - 1,
            });
        }
        after = sequence + 1;
        let headers = STANDARD.decode(r.headers)?;
        let payload = STANDARD.decode(r.data)?;
        bytes += (if headers.is_empty() { 30 } else { 34 })
            + r.subject.len() as u64
            + headers.len() as u64
            + payload.len() as u64;
        if bytes > 8 * 1024 * 1024 {
            return Err(bad("native stream exceeds one-block export byte limit"));
        }
        *stats.entry(r.subject.clone()).or_insert(0) += 1;
        messages.push(Message {
            sequence,
            timestamp_nanoseconds: go_ns(r.time)?,
            subject: r.subject,
            headers,
            payload,
        });
    }
    if !messages.is_empty() && after <= s.seq {
        deleted.push(SequenceRange {
            first: after,
            last: s.seq,
        });
    }
    let now = unix_ns()?;
    let window = s.config["duplicate_window"]
        .as_u64()
        .ok_or_else(|| bad("missing dedup window"))?;
    let recovered = recovered_ids(&messages, now, window)?;
    let active: BTreeMap<_, _> = s
        .dedup
        .into_iter()
        .filter(|(_, (_, t))| t.saturating_add(window) > now)
        .collect();
    if active != recovered || s.last_id != last_msg_id(&messages, s.seq)? {
        return Err(bad(
            "native dedup state cannot be reconstructed from Go-retained messages",
        ));
    }
    let first_timestamp_nanoseconds = messages.first().map(|m| m.timestamp_nanoseconds);
    Ok(ImportedStream {
        format: SNAPSHOT_FORMAT.into(),
        upstream_revision: UPSTREAM_REVISION.into(),
        metadata,
        created,
        name: name.into(),
        messages,
        consumers,
        state: StreamState {
            first_sequence: first,
            last_sequence: s.seq,
            first_timestamp_nanoseconds,
            last_timestamp_nanoseconds: index_time(s.last_time)?,
            live_bytes: bytes,
            subject_counts: stats,
            deleted_ranges: deleted,
            physical_erased_records: 0,
            physical_tombstones: 0,
        },
    })
}
