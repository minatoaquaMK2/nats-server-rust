// SPDX-License-Identifier: Apache-2.0
//! Bounded standalone sequential Direct Get batches. The serialized
//! broker gives each result page one view of local stream state.
use crate::start_time::first_at_or_after;
use crate::{start_time, stream::Record, subject, Message, Outcome, Stream};

mod multi;
use serde_json::Value;

pub(crate) const DEFAULT_PENDING_BYTES: usize = 64 << 20;
const PAGE_FRAMES: usize = 4096;
const EOB_RESERVE: usize = 256;

pub(crate) fn reply(
    stream: &Stream,
    name: &str,
    inbox: &str,
    mut req: Value,
    limit: usize,
) -> Outcome {
    let bad = || Outcome::single(Message::status(inbox, "408 Bad Request"));
    let missing = || Outcome::single(Message::status(inbox, "404 Message Not Found"));
    let Some(args) = req.as_object_mut() else {
        return bad();
    };
    let malformed = || Outcome::single(Message::status(inbox, "408 Malformed Request"));
    let no_headers = match args.remove("no_hdr") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => b,
        _ => return malformed(),
    };
    let mut number = |key: &str| match args.remove(key) {
        None | Some(Value::Null) => Some(0),
        Some(v) => v.as_u64(),
    };
    let Some(count) = number("batch") else {
        return bad();
    };
    let Some(soft_bytes) = number("max_bytes") else {
        return bad();
    };
    // Go unmarshals null and the zero values below as absent selectors.
    // Keep malformed types for validation instead of treating them as empty.
    args.retain(|key, value| match key.as_str() {
        "seq" => !value.is_null() && value.as_u64() != Some(0),
        "last_by_subj" | "next_by_subj" => !value.is_null() && value.as_str() != Some(""),
        _ => true,
    });
    let page = Page {
        no_headers,
        name,
        inbox,
        count,
        soft_bytes,
        limit,
        ceiling: None,
    };
    if let Some(multi_last) = args.remove("multi_last") {
        match multi_last {
            Value::Array(filters) if !filters.is_empty() => {
                return multi::reply(stream, page, &filters, args);
            }
            Value::Array(_) | Value::Null => {}
            _ => return Outcome::single(Message::status(inbox, "408 Malformed Request")),
        }
    }
    let cutoff = match args.remove("start_time") {
        None | Some(Value::Null) => None,
        Some(v) => match start_time::nanos(&v).and_then(|n| i64::try_from(n).ok()) {
            Some(nanos) => Some(nanos),
            None => return Outcome::single(Message::status(inbox, "408 Malformed Request")),
        },
    };
    if count == 0 && cutoff.is_none() {
        if args.is_empty() {
            return Outcome::single(Message::status(inbox, "408 Empty Request"));
        }
        return match stream.lookup(&req) {
            Err(e) if e["err_code"] == 10025 => malformed(),
            Ok((seq, record)) => Outcome::single(record.direct(inbox, name, seq, no_headers)),
            Err(e) if e["code"] == 404 => missing(),
            Err(_) => bad(),
        };
    }

    // Other selectors and output modes must not be silently ignored.
    let allowed = ["seq", "next_by_subj"];
    if args.keys().any(|k| !allowed.contains(&k.as_str())) {
        return bad();
    }
    let mut start = match args.get("seq") {
        None | Some(Value::Null) => 0,
        Some(v) => match v.as_u64() {
            Some(n) => n,
            None => return bad(),
        },
    };
    let filter = match args.get("next_by_subj") {
        None | Some(Value::Null) => "",
        Some(v) => match v.as_str() {
            Some(s) if s.is_empty() || subject::valid(s) => s,
            _ => return bad(),
        },
    };
    if let Some(cutoff) = cutoff {
        if start != 0 {
            return bad();
        }
        // Use the first retained sequence at the inclusive instant. This
        // is independent of subject filtering and never falls back to an
        // earlier retained record when the cutoff is beyond the tail.
        let Some(seq) = first_at_or_after(stream, cutoff) else {
            return missing();
        };
        start = seq;
    } else if start == 0 && filter.is_empty() {
        return Outcome::single(Message::status(inbox, "408 Empty Request"));
    }

    let matches = || {
        stream
            .messages
            .range(start..)
            .filter(|(_, record)| filter.is_empty() || subject::matches(filter, &record.subject))
    };
    if count == 0 {
        return matches().next().map_or_else(missing, |(&seq, record)| {
            Outcome::single(record.direct(inbox, name, seq, no_headers))
        });
    }
    let pending = matches().count();
    if pending == 0 {
        return missing();
    }
    emit_page(page, pending, matches().map(|(&seq, record)| (seq, record)))
}

struct Page<'a> {
    name: &'a str,
    inbox: &'a str,
    count: u64,
    soft_bytes: u64,
    limit: usize,
    ceiling: Option<u64>,
    no_headers: bool,
}

fn emit_page<'r>(
    page: Page<'_>,
    mut pending: usize,
    records: impl IntoIterator<Item = (u64, &'r Record)>,
) -> Outcome {
    let Page {
        name,
        inbox,
        count,
        soft_bytes,
        limit,
        ceiling,
        no_headers,
    } = page;
    // NATS counts only stored subject, header and payload bytes for the
    // caller's limit, and sends the complete crossing record. Independently
    // cap the buffered encoded page and its frame count in this engine.
    let soft_bytes = if soft_bytes == 0 {
        limit as u64
    } else {
        soft_bytes
    };
    let mut buffered_left = limit.saturating_sub(inbox.len().saturating_add(EOB_RESERVE));
    let mut stored_bytes = 0u64;
    let mut out = Vec::new();
    let mut previous = 0;
    for (seq, record) in records
        .into_iter()
        .take(count.min(PAGE_FRAMES as u64) as usize)
    {
        let stored = record
            .subject
            .len()
            .saturating_add(record.headers.len())
            .saturating_add(record.data.len());
        // This covers the added progress/identity fields and per-message
        // envelope without allocating a frame we cannot place in this page.
        let full = stored
            .saturating_add(name.len())
            .saturating_add(inbox.len())
            .saturating_add(256);
        if full > buffered_left {
            if out.is_empty() {
                return Outcome::single(Message::status(
                    inbox,
                    "413 Direct Batch Result Too Large",
                ));
            }
            break;
        }
        let mut frame = record.direct(inbox, name, seq, no_headers);
        // v2.15.4 decrements pending only when generating progress headers.
        // The end-of-batch frame always carries the last sequence sent.
        if !no_headers {
            pending -= 1;
            frame.headers.truncate(frame.headers.len() - 2);
            frame.headers.extend_from_slice(
                format!("Nats-Num-Pending: {pending}\r\nNats-Last-Sequence: {previous}\r\n\r\n")
                    .as_bytes(),
            );
        }
        out.push(frame);
        buffered_left -= full;
        previous = seq;
        stored_bytes = stored_bytes.saturating_add(stored as u64);
        if stored_bytes >= soft_bytes {
            break;
        }
    }
    let mut eob =
        format!("204 EOB\r\nNats-Num-Pending: {pending}\r\nNats-Last-Sequence: {previous}");
    if let Some(n) = ceiling {
        eob.push_str(&format!("\r\nNats-UpTo-Sequence: {n}"));
    }
    out.push(Message::status(inbox, &eob));
    Outcome {
        handled: true,
        messages: out,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config;
    use serde_json::json;

    fn events() -> Stream {
        let desc =
            json!({"name":"EVENTS","subjects":["events.>"],"storage":"memory","allow_direct":true});
        let mut stream = Stream::new(config::stream("EVENTS", &desc).unwrap(), 1);
        for (n, subject) in ["events.a", "events.outside.child", "events.b"]
            .into_iter()
            .enumerate()
        {
            stream
                .append(
                    subject,
                    b"NATS/1.0\r\nColor: violet\r\n\r\n",
                    &[n as u8; 128],
                    n as u64 + 4,
                )
                .unwrap();
        }
        stream
    }

    #[test]
    fn multilast_deduplicates_filters_and_keeps_the_requested_sequence_ceiling() {
        let mut stream = events();
        stream.append("events.a", &[], b"newer", 8).unwrap();
        let heads = ["events.*", "events.a"];
        let selected = reply(
            &stream,
            "EVENTS",
            "inbox",
            json!({"multi_last":heads, "up_to_seq":3, "batch":1}),
            DEFAULT_PENDING_BYTES,
        );
        let [first, end] = selected.messages.as_slice() else {
            panic!("one subject, then a resumable end-of-batch marker")
        };
        assert_eq!(first.payload, vec![0; 128]);
        assert_eq!(end.headers,b"NATS/1.0 204 EOB\r\nNats-Num-Pending: 1\r\nNats-Last-Sequence: 1\r\nNats-UpTo-Sequence: 3\r\n\r\n");
        let exhausted = reply(
            &stream,
            "EVENTS",
            "inbox",
            json!({"multi_last":heads, "seq":4, "up_to_seq":3}),
            DEFAULT_PENDING_BYTES,
        );
        assert_eq!(exhausted.messages.len(), 1);
        assert_eq!(exhausted.messages[0].headers,b"NATS/1.0 204 EOB\r\nNats-Num-Pending: 0\r\nNats-Last-Sequence: 0\r\nNats-UpTo-Sequence: 3\r\n\r\n");
    }

    #[test]
    fn timestamp_cutoff_is_inclusive_ties_are_ordered_and_the_future_does_not_fall_back() {
        let mut stream = events();
        // Same-clock consecutive publications remain sequence-ordered.
        stream.messages.get_mut(&1).unwrap().time = 5;
        let first = first_at_or_after(&stream, 5);
        assert_eq!(first, Some(1));
        assert_eq!(first_at_or_after(&stream, 6), Some(3));
        assert_eq!(first_at_or_after(&stream, -1), Some(1));
        assert_eq!(first_at_or_after(&stream, 7), None);

        let r = reply(
            &stream,
            "EVENTS",
            "inbox",
            json!({"start_time":"1970-01-01T00:00:00.000000005Z",
                             "next_by_subj":"events.b","batch":1}),
            DEFAULT_PENDING_BYTES,
        );
        let [one, done] = r.messages.as_slice() else {
            panic!("one record and EOB")
        };
        assert!(one.headers.windows(17).any(|h| h == b"Nats-Sequence: 3\r"));
        assert_eq!(
            done.headers,
            b"NATS/1.0 204 EOB\r\nNats-Num-Pending: 0\r\nNats-Last-Sequence: 3\r\n\r\n"
        );
    }

    #[test]
    fn wildcard_eob_tracks_only_matching_records_and_the_previous_delivered_sequence() {
        let stream = events();
        let out = reply(
            &stream,
            "EVENTS",
            "inbox",
            json!({"seq":1,"next_by_subj":"events.*","batch":2}),
            DEFAULT_PENDING_BYTES,
        );
        let [first, second, end] = out.messages.as_slice() else {
            panic!("expected two filtered reads and EOB")
        };
        assert_eq!(first.payload, vec![0; 128]);
        assert_eq!(second.payload, vec![2; 128]);
        assert!(first
            .headers
            .ends_with(b"Nats-Num-Pending: 1\r\nNats-Last-Sequence: 0\r\n\r\n"));
        assert!(second
            .headers
            .ends_with(b"Nats-Num-Pending: 0\r\nNats-Last-Sequence: 1\r\n\r\n"));
        assert_eq!(
            end.headers,
            b"NATS/1.0 204 EOB\r\nNats-Num-Pending: 0\r\nNats-Last-Sequence: 3\r\n\r\n"
        );
        assert_eq!(stream.messages.len(), 3);
    }

    #[test]
    fn complete_crossing_record_and_native_buffer_bound_both_leave_a_resumable_suffix() {
        let stream = events();
        let req = |max_bytes| json!({"seq":1,"batch":3,"max_bytes":max_bytes});
        let a = reply(&stream, "EVENTS", "inbox", req(1), DEFAULT_PENDING_BYTES);
        let b = reply(&stream, "EVENTS", "inbox", req(0), 920);
        for out in [a, b] {
            let [first, end] = out.messages.as_slice() else {
                panic!("one complete record then EOB")
            };
            assert_eq!(first.payload, vec![0; 128]);
            assert_eq!(
                end.headers,
                b"NATS/1.0 204 EOB\r\nNats-Num-Pending: 2\r\nNats-Last-Sequence: 1\r\n\r\n"
            );
        }
    }
}
