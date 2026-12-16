// SPDX-License-Identifier: Apache-2.0
//! Consumer pause state. Only the absolute UTC deadline lives in the durable
//! configuration. The once-only advisory timer belongs to the current process.
use crate::{err, json, timestamp, Answer, Message, Value};
use rand::{distributions::Alphanumeric, Rng};
use time::{format_description::well_known::Rfc3339, OffsetDateTime, UtcOffset};

pub(crate) const ZERO: &str = "0001-01-01T00:00:00Z";

fn invalid() -> Value {
    err(400, 10025, "invalid JSON: expected RFC 3339 pause_until")
}

fn parse(value: &str) -> Answer<OffsetDateTime> {
    let bytes = value.as_bytes();
    if bytes.get(10) != Some(&b'T')
        || bytes.last() == Some(&b'z')
        || bytes.get(17..19) == Some(b"60")
    {
        return Err(invalid());
    }
    OffsetDateTime::parse(value, &Rfc3339)
        .ok()
        .and_then(|t| t.checked_to_offset(UtcOffset::UTC))
        .ok_or_else(invalid)
}

pub(crate) fn canonical(value: &Value) -> Answer<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }
    let time = parse(value.as_str().ok_or_else(invalid)?)?;
    time.format(&Rfc3339).map(Some).map_err(|_| invalid())
}

pub(crate) fn set(config: &mut Value, deadline: Option<String>) {
    config["metadata"]["_nats.req.level"] =
        json!(if matches!(deadline.as_deref(), None | Some(ZERO)) {
            "0"
        } else {
            "1"
        });
    if let Some(deadline) = deadline {
        config["pause_until"] = json!(deadline);
    } else if let Some(config) = config.as_object_mut() {
        config.remove("pause_until");
    }
}

pub(crate) fn request(payload: &[u8]) -> Answer<Option<String>> {
    // In this endpoint the Go request decoder is selected only for
    // object/array-looking bodies; no body explicitly clears the deadline.
    let first = payload.iter().copied().find(|b| !b.is_ascii_whitespace());
    if !matches!(first, Some(b'{' | b'[')) {
        return Ok(None);
    }
    let value: Value = serde_json::from_slice(payload).map_err(|_| invalid())?;
    let obj = value.as_object().ok_or_else(invalid)?;
    if obj.keys().any(|key| key != "pause_until") {
        return Err(err(400, 10025, "invalid JSON: unknown pause field"));
    }
    Ok(canonical(&value["pause_until"])?.filter(|s| s != ZERO))
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Clock {
    // Signed and wider than the runtime clock; year one, pre-epoch and
    // far-future absolute values are represented without integer wrapping.
    nanos: i128,
    armed: bool,
}

impl Clock {
    pub(crate) fn from_config(cfg: &Value, now: u64) -> Self {
        let nanos = cfg["pause_until"]
            .as_str()
            .and_then(|s| parse(s).ok())
            .map_or(0, |t| t.unix_timestamp_nanos());
        Self {
            nanos,
            armed: nanos > i128::from(now),
        }
    }

    pub(crate) fn paused(&self, now: u64) -> bool {
        self.nanos > i128::from(now)
    }

    pub(crate) fn due(&self, now: u64) -> bool {
        self.armed && !self.paused(now)
    }

    pub(crate) fn take_expiry(&mut self, now: u64) -> bool {
        if self.due(now) {
            self.armed = false;
            true
        } else {
            false
        }
    }

    pub(crate) fn annotate(&self, json: &mut Value, now: u64) {
        if self.paused(now) {
            json["paused"] = json!(true);
            json["pause_remaining"] =
                json!((self.nanos - i128::from(now)).min(i128::from(i64::MAX)) as i64);
        }
    }
}

pub(crate) fn advisory(stream: &str, config: &Value, paused: bool, now: u64) -> Message {
    let consumer = config["name"].as_str().unwrap_or("");
    let event_id: String = rand::thread_rng()
        .sample_iter(Alphanumeric)
        .take(22)
        .map(char::from)
        .collect();
    Message::json(
        &format!("$JS.EVENT.ADVISORY.CONSUMER.PAUSE.{stream}.{consumer}"),
        json!({
            "type":"io.nats.jetstream.advisory.v1.consumer_pause",
            "id":event_id,"timestamp":timestamp(now),"stream":stream,
            "consumer":consumer,"paused":paused,
            "pause_until":config["pause_until"].as_str().unwrap_or(ZERO),
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_time_and_once_only_transition() {
        let stamp = canonical(&json!("2026-01-02T02:03:04.000120+02:00")).unwrap();
        assert_eq!(stamp.as_deref(), Some("2026-01-02T00:03:04.00012Z"));
        let at = parse(stamp.as_deref().unwrap())
            .unwrap()
            .unix_timestamp_nanos() as u64;
        let mut c = Clock::from_config(&json!({"pause_until":stamp}), at - 1);
        let mut info = json!({});
        c.annotate(&mut info, at - 1);
        assert_eq!(info, json!({"paused":true,"pause_remaining":1}));
        assert!(c.paused(at - 1));
        assert!(!c.due(at - 1));
        assert!(!c.paused(at));
        assert!(c.take_expiry(at));
        assert!(!c.take_expiry(at + 1));
        assert!(!Clock::from_config(&json!({"pause_until":stamp}), at + 1).due(at + 1));
    }

    #[test]
    fn zero_and_elapsed_unix_epoch_are_distinct() {
        assert_eq!(
            request(br#"{"pause_until":"1970-01-01T00:00:00Z"}"#)
                .unwrap()
                .as_deref(),
            Some("1970-01-01T00:00:00Z")
        );
        assert_eq!(
            request(br#"{"pause_until":"0001-01-01T00:00:00Z"}"#).unwrap(),
            None
        );
        for invalid in [
            json!(true),
            json!("2026-02-30T00:00:00Z"),
            json!("2026-02-01T00:00:60Z"),
            json!("2026-02-01t00:00:00z"),
        ] {
            assert_eq!(canonical(&invalid).unwrap_err()["err_code"], 10025);
        }
    }
}
