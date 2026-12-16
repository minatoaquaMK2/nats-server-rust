// SPDX-License-Identifier: Apache-2.0
//! Standalone consumer ACK timeout schedules. NAK without a delay is an
//! explicit request to retry rather than a timeout scheduled by BackOff.
use crate::{err, json, Answer, Value};

const DEFAULT_NS: u64 = 30_000_000_000;

pub(crate) fn from_value(value: &Value) -> Answer<Vec<u64>> {
    if value.is_null() {
        return Ok(Vec::new());
    }
    let bad_json = || {
        err(
            400,
            10025,
            "invalid JSON: backoff must be durations in nanoseconds",
        )
    };
    let values = value.as_array().ok_or_else(bad_json)?;
    values
        .iter()
        .map(|v| {
            // A null entry decodes to the initial zero-value duration.
            let raw = if v.is_null() {
                0
            } else {
                v.as_i64().ok_or_else(bad_json)?
            };
            u64::try_from(raw).map_err(|_| err(400, 10184, "consumer backoff needs to be positive"))
        })
        .collect()
}

pub(crate) fn has_schedule(config: &Value) -> bool {
    config["backoff"]
        .as_array()
        .is_some_and(|list| !list.is_empty())
}

pub(crate) fn set(config: &mut Value, steps: Vec<u64>) -> Answer<()> {
    let Some(first) = steps.first().copied() else {
        return Ok(());
    };
    if let Some(cap) = config["max_deliver"].as_u64() {
        if steps.len() as u64 > cap {
            return Err(err(
                400,
                10116,
                "max deliver is required to be > length of backoff values",
            ));
        }
    }
    if first == 0 {
        // The Go decoder omits a zero ack_wait; its timeout checker is
        // dormant while AckWait is zero. Ordinary NAK remains independent.
        config.as_object_mut().unwrap().remove("ack_wait");
    } else {
        config["ack_wait"] = json!(first);
    }
    config["backoff"] = json!(steps);
    Ok(())
}

pub(crate) fn delay(config: &Value, deliveries: u64) -> Option<u64> {
    if let Some(values) = config["backoff"].as_array().filter(|x| !x.is_empty()) {
        // Delivery #1 waits at index zero; a short schedule repeats the tail.
        let index = deliveries.saturating_sub(1).min(values.len() as u64 - 1) as usize;
        if values[0].as_u64() == Some(0) {
            return None;
        }
        return values[index].as_u64();
    }
    Some(config["ack_wait"].as_u64().unwrap_or(DEFAULT_NS))
}

pub(crate) fn deadline(config: &Value, deliveries: u64, now: u64) -> u64 {
    delay(config, deliveries).map_or(u64::MAX, |wait| now.saturating_add(wait))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_uses_delivery_count_then_clamps_to_tail() {
        let mut config = json!({"ack_wait":8,"max_deliver":8});
        set(&mut config, vec![20, 180, 35]).unwrap();
        assert_eq!(config["ack_wait"], 20);
        assert_eq!(
            (1..=7).map(|n| delay(&config, n)).collect::<Vec<_>>(),
            vec![
                Some(20),
                Some(180),
                Some(35),
                Some(35),
                Some(35),
                Some(35),
                Some(35)
            ]
        );
        assert_eq!(deadline(&config, u64::MAX, u64::MAX - 1), u64::MAX);
    }

    #[test]
    fn zero_first_is_dormant_and_bad_duration_is_rejected() {
        let mut config = json!({"ack_wait":8,"max_deliver":2});
        set(&mut config, vec![0, 20]).unwrap();
        assert!(config.get("ack_wait").is_none());
        assert_eq!(deadline(&config, 1, 9), u64::MAX);
        assert_eq!(from_value(&json!([0, -1])).unwrap_err()["err_code"], 10184);
        assert_eq!(from_value(&json!([0, "5"])).unwrap_err()["err_code"], 10025);
        assert_eq!(
            set(&mut config, vec![1, 2, 3]).unwrap_err()["err_code"],
            10116
        );
    }
}
