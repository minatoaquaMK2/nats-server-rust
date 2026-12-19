// SPDX-License-Identifier: Apache-2.0
//! Fail unsupported requests before mutating the live engine. The encoder also
//! verifies every staged file before publication.
use super::{disk, invalid, io, BTreeMap};
use crate::{config, err, subject, timestamp, Answer, State, Stream};
use serde_json::{json, Value};

pub(crate) fn check_stream(state: &State, name: &str, cfg: &Value) -> Answer<()> {
    let patterns = &cfg["subjects"];
    if state.streams.keys().any(|k| k != name)
        || !patterns.as_array().is_some_and(|p| p.len() == 1)
        || !patterns[0]
            .as_str()
            .is_some_and(|p| p.len() <= u16::MAX as usize)
        || *cfg
            != config::stream(
                name,
                &json!({"name":name,"storage":"file","subjects":patterns}),
            )?
    {
        return Err(err(
            400,
            10003,
            "expected one default file stream with one subject",
        ));
    }
    Ok(())
}

pub(crate) fn check_consumer(stream: &Stream, name: &str, cfg: &Value) -> Answer<()> {
    let default = config::consumer(
        name,
        &json!({
            "durable_name":name,"ack_policy":"explicit","deliver_policy":"all"
        }),
    )?;
    if stream.consumers.keys().any(|key| key != name) || *cfg != default {
        return Err(err(
            400,
            10003,
            "expected one default explicit-ACK pull durable",
        ));
    }
    Ok(())
}

fn message_id(headers: &[u8]) -> Answer<Option<&str>> {
    if headers.is_empty() {
        return Ok(None);
    }
    let malformed = || err(400, 10003, "unsupported Go FileStore message header");
    let lines = headers
        .strip_prefix(b"NATS/1.0\r\n")
        .and_then(|h| h.strip_suffix(b"\r\n"))
        .ok_or_else(malformed)?;
    let mut id = None;
    for line in lines.split_inclusive(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r\n").ok_or_else(malformed)?;
        let colon = line.iter().position(|&b| b == b':').ok_or_else(malformed)?;
        let (key, value) = line.split_at(colon);
        if key.is_empty() || !key.iter().all(u8::is_ascii_graphic) || value.contains(&b'\r') {
            return Err(malformed());
        }
        if key.eq_ignore_ascii_case(b"Nats-Msg-Id") {
            // Go reconstructs the dedup map from the original header bytes.
            let token = std::str::from_utf8(&value[1..])
                .map_err(|_| malformed())?
                .trim_start_matches(' ');
            if key != b"Nats-Msg-Id"
                || token.is_empty()
                || !token.bytes().all(|b| b.is_ascii_graphic())
                || id.replace(token).is_some()
            {
                return Err(malformed());
            }
        } else if key
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"Nats-"))
        {
            return Err(malformed());
        }
    }
    Ok(id)
}

pub(crate) fn check_publish(
    stream: &Stream,
    subject: &str,
    headers: &[u8],
    data: &[u8],
) -> Answer<()> {
    if subject.len() > u16::MAX as usize || !subject::valid(subject) || subject.contains(['*', '>'])
    {
        return Err(err(400, 10003, "invalid Go FileStore subject"));
    }
    if message_id(headers)?.is_some_and(|id| stream.dedup.contains_key(id)) {
        return Ok(());
    }
    let extra = if headers.is_empty() { 30 } else { 34 };
    let bytes = [subject.len(), headers.len(), data.len(), extra]
        .iter()
        .fold(stream.bytes(), |n, &len| n.saturating_add(len as u64));
    if stream.messages.len() >= disk::CHECKPOINT_ITEMS || bytes > disk::CHECKPOINT_BYTES {
        return Err(err(400, 10003, "one-block Go FileStore capacity exceeded"));
    }
    Ok(())
}

fn metadata(cfg: &Value, created: u64) -> io::Result<(Value, String)> {
    let mut meta = cfg.clone();
    let markers = meta["metadata"]
        .as_object_mut()
        .ok_or_else(|| invalid("missing metadata"))?;
    markers.remove("_nats.ver");
    markers.remove("_nats.level");
    let created = timestamp(created);
    meta["Created"] = json!(created);
    Ok((meta, created))
}

fn consumers(stream: &Stream) -> io::Result<BTreeMap<String, disk::Consumer>> {
    let mut result = BTreeMap::new();
    for (name, c) in &stream.consumers {
        check_consumer(stream, name, &c.config).map_err(|_| invalid("durable profile changed"))?;
        let (mut metadata, created) = metadata(&c.config, c.created)?;
        metadata["Name"] = json!(name);
        // Share the engine's sequence/timer projection. No archive is encoded.
        let state = c
            .go_state(stream)
            .ok_or_else(|| invalid("invalid pull state"))?;
        let mut pending = BTreeMap::new();
        for (seq, p) in state.pending {
            if p.timestamp <= 0
                || seq <= state.ack_floor.stream
                || p.sequence <= state.ack_floor.consumer
            {
                return Err(invalid("invalid pending sequence or timer"));
            }
            // v2 o.dat stores the base of the current attempt in whole seconds.
            const SEC: i64 = 1_000_000_000;
            pending.insert(
                seq,
                disk::Pending {
                    consumer_sequence: p.sequence,
                    timestamp_nanoseconds: p.timestamp / SEC * SEC,
                },
            );
        }
        result.insert(
            name.clone(),
            disk::Consumer {
                created,
                metadata,
                delivered: disk::SequencePair {
                    consumer: state.delivered.consumer,
                    stream: state.delivered.stream,
                },
                ack_floor: disk::SequencePair {
                    consumer: state.ack_floor.consumer,
                    stream: state.ack_floor.stream,
                },
                pending,
                redelivered: state.redelivered,
            },
        );
    }
    Ok(result)
}

pub(super) fn checkpoint(state: &State) -> io::Result<disk::ImportedStream> {
    let (name, s) = state
        .streams
        .first_key_value()
        .ok_or_else(|| invalid("missing stream"))?;
    check_stream(state, name, &s.config).map_err(|_| invalid("stream profile changed"))?;
    if s.seq != s.messages.len() as u64 {
        return Err(invalid("unexpected stream state"));
    }
    let (metadata, created) = metadata(&s.config, s.created)?;
    let mut messages = Vec::with_capacity(s.messages.len());
    let mut subject_counts = BTreeMap::new();
    for (&sequence, record) in &s.messages {
        if record.ttl != 0 || record.time == 0 || sequence != messages.len() as u64 + 1 {
            return Err(invalid("invalid message extent"));
        }
        *subject_counts.entry(record.subject.clone()).or_default() += 1;
        messages.push(disk::Message {
            sequence,
            timestamp_nanoseconds: i64::try_from(record.time)
                .map_err(|_| invalid("invalid timestamp"))?,
            subject: record.subject.clone(),
            headers: record.headers.clone(),
            payload: record.data.clone(),
        });
    }
    Ok(disk::ImportedStream {
        format: disk::SNAPSHOT_FORMAT.into(),
        upstream_revision: disk::UPSTREAM_REVISION.into(),
        name: name.clone(),
        created,
        metadata,
        state: disk::StreamState {
            first_sequence: s.first(),
            last_sequence: s.seq,
            first_timestamp_nanoseconds: messages.first().map(|m| m.timestamp_nanoseconds),
            last_timestamp_nanoseconds: messages.last().map(|m| m.timestamp_nanoseconds),
            live_bytes: s.bytes(),
            subject_counts,
            deleted_ranges: Vec::new(),
            physical_tombstones: 0,
            physical_erased_records: 0,
        },
        messages,
        consumers: consumers(s)?,
    })
}

fn created(value: &str) -> io::Result<u64> {
    use time::{format_description::well_known::Rfc3339, OffsetDateTime};
    OffsetDateTime::parse(value, &Rfc3339)
        .ok()
        .and_then(|date| u64::try_from(date.unix_timestamp_nanos()).ok())
        .filter(|&ns| ns != 0)
        .ok_or_else(|| invalid("invalid creation time"))
}

/// Rebuild the in-memory engine directly from a strict FileStore read. No
/// archive, API replay, shadow image or temporary destination is involved.
pub(super) fn recover(image: disk::ImportedStream) -> io::Result<State> {
    if image.messages.is_empty()
        || image.consumers.len() > 1
        || image.state.first_sequence != 1
        || image.state.last_sequence != image.messages.len() as u64
        || image.state.live_bytes > disk::CHECKPOINT_BYTES
        || image.messages.len() > disk::CHECKPOINT_ITEMS
    {
        return Err(invalid("expected one complete, nonempty stream"));
    }
    let cfg = config::stream(
        &image.name,
        &json!({
            "name":image.name,"subjects":image.metadata["subjects"],"storage":"file"
        }),
    )
    .map_err(|_| invalid("bad stream configuration"))?;
    let mut stream = Stream::new(cfg, created(&image.created)?);
    let window = stream.config["duplicate_window"]
        .as_u64()
        .ok_or_else(|| invalid("missing dedup window"))?;
    for msg in &image.messages {
        if msg.sequence != stream.seq + 1
            || msg.timestamp_nanoseconds <= 0
            || !stream.matches(&msg.subject)
        {
            return Err(invalid("incomplete stream history"));
        }
        let time = msg.timestamp_nanoseconds as u64;
        let id = message_id(&msg.headers).map_err(|_| invalid("unsupported stored header"))?;
        if let Some(id) = id {
            if let Some((_, previous)) = stream.dedup.insert(id.into(), (msg.sequence, time)) {
                if time.saturating_sub(previous) < window {
                    return Err(invalid("overlapping duplicate message IDs"));
                }
            }
        }
        stream.last_id = id.unwrap_or_default().into();
        stream.seq = msg.sequence;
        stream.last_time = time;
        stream.messages.insert(
            msg.sequence,
            crate::Record {
                subject: msg.subject.clone(),
                headers: msg.headers.clone(),
                data: msg.payload.clone(),
                time,
                ttl: 0,
            },
        );
    }
    for (name, consumer) in &image.consumers {
        use crate::go_snapshot::{GoConsumerState, GoSequencePair};
        let n = consumer.ack_floor.consumer;
        if n == 0
            || n != consumer.ack_floor.stream
            || consumer.delivered != consumer.ack_floor
            || !consumer.pending.is_empty()
            || !consumer.redelivered.is_empty()
        {
            return Err(invalid("expected a fully acknowledged prefix"));
        }
        let cfg = config::consumer(
            name,
            &json!({
                "durable_name":name, "ack_policy":"explicit", "deliver_policy":"all"
            }),
        )
        .map_err(|_| invalid("bad durable configuration"))?;
        let pair = || GoSequencePair {
            consumer: n,
            stream: n,
        };
        let position = GoConsumerState {
            delivered: pair(),
            ack_floor: pair(),
            pending: BTreeMap::new(),
            redelivered: BTreeMap::new(),
        };
        let restored =
            crate::Consumer::from_go_state(cfg, position, &stream, created(&consumer.created)?)
                .ok_or_else(|| invalid("bad durable position"))?;
        stream.consumers.insert(name.clone(), restored);
    }
    stream.expire(crate::now());
    let state = State {
        streams: BTreeMap::from([(image.name.clone(), stream)]),
    };
    // Before permitting a write, demand exact round-trip equality, including
    // metadata, message extent, byte accounting, deleted ranges and timers.
    if !state.valid_image() || checkpoint(&state)? != image {
        return Err(invalid("checkpoint outside writable Go FileStore profile"));
    }
    Ok(state)
}
