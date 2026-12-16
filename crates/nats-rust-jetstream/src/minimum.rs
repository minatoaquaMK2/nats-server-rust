// SPDX-License-Identifier: Apache-2.0
//! Header-level negotiation for the supported JetStream request handlers.
//! This is neither an asset's _nats.req.level nor an ordinary publication
//! constraint. Keep data, acknowledgements and snapshot chunks untouched.

use crate::{err, json, pause, Value};

/// The level advertised to clients, also used by the request decoder.
pub const API_LEVEL: i64 = 5;
pub(crate) const STATUS: &str = "412 Required Api Level";

pub(crate) fn rejects(headers: &[u8]) -> bool {
    // v2.15.4 server/client.go sliceHeader is byte-exact, selects the
    // first occurrence and skips only ASCII spaces immediately after ':'.
    // The generic stream header helper intentionally has different rules.
    const FIELD: &[u8] = b"\r\nNats-Required-Api-Level:";
    let Some(index) = headers.windows(FIELD.len()).position(|w| w == FIELD) else {
        return false;
    };
    let rest = &headers[index + FIELD.len()..];
    let end = rest
        .windows(2)
        .position(|w| w == b"\r\n")
        .unwrap_or(rest.len());
    let value = &rest[..end];
    let Some(start) = value.iter().position(|b| *b != b' ') else {
        return false;
    };
    // strconv.Atoi on the pinned amd64 reference is signed 64-bit.
    !std::str::from_utf8(&value[start..])
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .is_some_and(|minimum| minimum <= API_LEVEL)
}

pub(crate) fn error() -> Value {
    err(412, 10185, "JetStream minimum api level required")
}

pub(crate) fn request_error(kind: &str, payload: &[u8]) -> Value {
    // On three management handlers an envelope check precedes negotiation.
    // No store lookup, subscription or consumer mutation occurs here.
    match kind {
        "consumer_pause" => {
            if let Err(e) = pause::request(payload) {
                return e;
            }
        }
        "consumer_info" if !payload.is_empty() => {
            if !matches!(serde_json::from_slice::<Value>(payload), Ok(Value::Object(m)) if m.is_empty())
            {
                return err(400, 10038, "expected an empty request payload");
            }
        }
        "consumer_create" if !payload.is_empty() => {
            if !matches!(
                serde_json::from_slice::<Value>(payload),
                Ok(Value::Object(_) | Value::Null)
            ) {
                return err(400, 10025, "invalid JSON");
            }
        }
        _ => {}
    }
    error()
}

/// Go retains zero values for non-omitempty response fields, even on error.
pub(crate) fn envelope(kind: &str, error: Value) -> Value {
    match kind {
        "stream_info" => json!({"error":error,"total":0,"offset":0,"limit":0}),
        "consumer_pause" => json!({"error":error,"paused":false,"pause_until":pause::ZERO}),
        _ if error["err_code"] != 10185 => json!({"error":error}),
        "stream_list" => json!({"error":error,"total":0,"offset":0,"limit":0,"streams":[]}),
        "stream_names" => json!({"error":error,"total":0,"offset":0,"limit":0,"streams":null}),
        "consumer_list" | "consumer_names" => {
            json!({"error":error,"total":0,"offset":0,"limit":0,"consumers":[]})
        }
        "stream_purge" => json!({"error":error,"purged":0}),
        "stream_restore" => json!({"error":error,"deliver_subject":""}),
        _ => json!({"error":error}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level(s: &[u8]) -> bool {
        rejects(
            &[
                b"NATS/1.0\r\nNats-Required-Api-Level: ".as_slice(),
                s,
                b"\r\n\r\n",
            ]
            .concat(),
        )
    }

    #[test]
    fn signed_integer_admission() {
        assert_eq!(API_LEVEL, 5);
        for n in -1024i64..=1024 {
            assert_eq!(level(n.to_string().as_bytes()), n > 5, "{n}");
        }
        for s in [
            "",
            "  ",
            "   +005",
            "-9223372036854775808",
            "-0",
            "00000000000000000000000000000000000005",
        ] {
            assert!(!level(s.as_bytes()), "{s}");
        }
        for s in [
            "+",
            "6",
            "-9223372036854775809",
            "9223372036854775808",
            "NaN",
            "5 ",
            "\t5",
            "5.0",
        ] {
            assert!(level(s.as_bytes()), "{s}");
        }
        assert!(level(&[0xff]));
    }

    #[test]
    fn first_exact_field() {
        assert!(!rejects(b""));
        assert!(!rejects(b"NATS/1.0\r\nnats-required-api-level: 6\r\n\r\n"));
        assert!(!rejects(
            b"NATS/1.0\r\nX-Nats-Required-Api-Level: 6\r\n\r\n"
        ));
        assert!(!level(b"5\r\nNats-Required-Api-Level: 6"));
        assert!(level(b"6\r\nNats-Required-Api-Level: 5"));
        assert!(rejects(
            b"NATS/1.0\r\nX: note\r\nNats-Required-Api-Level:6\r\n\r\n"
        ));
    }
    #[test]
    fn reported_level_governs_the_supported_read_handler() {
        let root = tempfile::tempdir().unwrap();
        let mut engine = crate::Engine::open(root.path()).unwrap();
        let min = engine.stats()["api"]["level"].as_i64().unwrap();
        let query = |e: &mut crate::Engine, minimum: i64| {
            let headers = format!("NATS/1.0\r\nNats-Required-Api-Level: {minimum}\r\n\r\n");
            let result = e.publish(
                "$JS.API.INFO",
                Some("client.reply"),
                headers.as_bytes(),
                b"",
            );
            assert!(result.handled);
            assert_eq!(result.messages.len(), 1);
            serde_json::from_slice::<Value>(&result.messages[0].payload).unwrap()
        };
        assert_eq!(query(&mut engine, min + 1)["error"], error());
        assert_eq!(engine.stats()["api"]["total"], 1);
        assert_eq!(engine.stats()["api"]["errors"], 1);
        assert!(query(&mut engine, min)["error"].is_null());
        assert_eq!(engine.stats()["api"]["total"], 2);
    }
}
