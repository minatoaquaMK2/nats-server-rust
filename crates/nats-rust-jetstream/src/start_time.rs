// SPDX-License-Identifier: Apache-2.0
//! Parse a consumer's time-based start configuration without losing nanoseconds.
//! The server retains the supplied numeric UTC offset but compares instants.
use crate::{err, Answer, Value};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

fn invalid() -> Value {
    err(400, 10025, "invalid JSON: expected RFC 3339 opt_start_time")
}

fn parse(raw: &str) -> Answer<OffsetDateTime> {
    let b = raw.as_bytes();
    if b.get(10) != Some(&b'T') || b.last() == Some(&b'z') || b.get(17..19) == Some(b"60") {
        return Err(invalid());
    }
    OffsetDateTime::parse(raw, &Rfc3339).map_err(|_| invalid())
}

pub(crate) fn canonical(v: &Value) -> Answer<Option<String>> {
    if v.is_null() {
        return Ok(None);
    }
    parse(v.as_str().ok_or_else(invalid)?)?
        .format(&Rfc3339)
        .map(Some)
        .map_err(|_| invalid())
}

pub(crate) fn nanos(v: &Value) -> Option<i128> {
    v.as_str()
        .and_then(|s| parse(s).ok())
        .map(|t| t.unix_timestamp_nanos())
}

/// First retained sequence at or after the inclusive cutoff for both GET APIs.
pub(crate) fn first_at_or_after(stream: &crate::Stream, cutoff: i64) -> Option<u64> {
    stream
        .messages
        .iter()
        .find_map(|(&seq, record)| (i128::from(record.time) >= i128::from(cutoff)).then_some(seq))
}

pub(crate) fn immutable_error() -> Value {
    err(500, 10012, "start time can not be updated")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn local_offset_representation_and_instant_are_separate() {
        let z = json!("2026-12-16T09:15:03.000000123Z");
        let east = json!("2026-12-16T10:15:03.000000123+01:00");
        let later = json!("2026-12-16T10:15:03.000000124+01:00");
        assert_eq!(canonical(&east).unwrap().as_deref(), east.as_str());
        assert_eq!(nanos(&z), nanos(&east));
        assert_eq!(nanos(&later).unwrap() - nanos(&z).unwrap(), 1);
        assert!(nanos(&json!("0001-01-01T00:00:00Z")).unwrap() < 0);
        assert!(nanos(&Value::Null).is_none());
    }

    #[test]
    fn malformed_or_wrong_type_has_invalid_json_error() {
        for invalid in [
            json!(5),
            json!("2026-02-30T00:00:00Z"),
            json!("2026-12-31T23:59:60Z"),
            json!("2026-01-01t00:00:00z"),
        ] {
            assert_eq!(canonical(&invalid).unwrap_err()["err_code"], 10025);
        }
    }
}
