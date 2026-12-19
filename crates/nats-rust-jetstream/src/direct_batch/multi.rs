// SPDX-License-Identifier: Apache-2.0
//! Bounded last-per-concrete-subject pages. The ceiling is part of the
//! result; clients replay it to keep a stable view across later writes.
use super::{emit_page, first_at_or_after, Page};
use crate::{start_time, subject, Message, Outcome, Stream};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

const MAX_RESULTS: usize = 1024;
const MAX_FILTERS: usize = 1024;

pub(super) fn reply(
    stream: &Stream,
    mut page: Page<'_>,
    filters: &[Value],
    args: &Map<String, Value>,
) -> Outcome {
    let inbox = page.inbox;
    let bad = || Outcome::single(Message::status(inbox, "408 Bad Request"));
    let malformed = || Outcome::single(Message::status(inbox, "408 Malformed Request"));
    let empty = || Outcome::single(Message::status(inbox, "404 No Results"));
    if args
        .keys()
        .any(|k| !["seq", "up_to_seq", "up_to_time"].contains(&k.as_str()))
    {
        return bad();
    }
    if filters.len() > MAX_FILTERS {
        return Outcome::single(Message::status(inbox, "413 Too Many Filters"));
    }
    let mut subjects = Vec::with_capacity(filters.len());
    for filter in filters {
        let Some(pattern) = filter.as_str() else {
            return malformed();
        };
        if !subject::valid(pattern) {
            return bad();
        }
        subjects.push(pattern);
    }
    let number = |key| match args.get(key) {
        None | Some(Value::Null) => Some(0),
        Some(v) => v.as_u64(),
    };
    let (Some(from), Some(to)) = (number("seq"), number("up_to_seq")) else {
        return malformed();
    };
    let until = match args.get("up_to_time") {
        None | Some(Value::Null) => to,
        Some(v) => {
            if to > 0 {
                return bad();
            }
            let Some(t) = start_time::nanos(v).and_then(|n| i64::try_from(n).ok()) else {
                return malformed();
            };
            let inclusive_start =
                first_at_or_after(stream, t).unwrap_or_else(|| stream.seq.saturating_add(1));
            // The published Direct Get time ceiling is exclusive: start
            // of time-selection minus one, rather than the selected row.
            if inclusive_start <= stream.first() {
                return empty();
            }
            inclusive_start - 1
        }
    };
    let ceiling = if until == 0 { stream.seq } else { until };

    // Walk retained records at or before the ceiling from newest to oldest.
    // A concrete subject contributes only once even when filters overlap.
    // Check the universe before dropping the consumer-supplied resume
    // prefix, matching the upstream cardinality guard across all pages.
    let mut latest = BTreeMap::new();
    for (&seq, record) in stream.messages.range(..=ceiling).rev() {
        let name = record.subject.as_str();
        if !latest.contains_key(name) && subjects.iter().any(|f| subject::matches(f, name)) {
            latest.insert(name, (seq, record));
            if latest.len() > MAX_RESULTS {
                return Outcome::single(Message::status(inbox, "413 Too Many Results"));
            }
        }
    }
    if latest.is_empty() {
        return empty();
    }
    let mut results: Vec<_> = latest
        .into_values()
        .filter(|(seq, _)| *seq >= from)
        .collect();
    results.sort_unstable_by_key(|(seq, _)| *seq);
    // v2.15.4 MultiLast always attaches subject and sequence metadata.
    page.no_headers = false;
    page.ceiling = Some(ceiling);
    if page.count == 0 {
        page.count = MAX_RESULTS as u64;
    }
    // A valid snapshot with no records remaining beyond the requested
    // resume position still returns an EOB with its frozen ceiling.
    emit_page(page, results.len(), results)
}
