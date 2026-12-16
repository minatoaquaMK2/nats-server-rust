// SPDX-License-Identifier: Apache-2.0
//! Nats-TTL accepts whole seconds, a Go duration (rounded down to seconds),
//! or "never". Unlike stream max_age, the wire TTL is not in nanoseconds.
use crate::{err, Answer};
const SECOND: u64 = 1_000_000_000;

fn duration(mut text: &str) -> Option<u64> {
    if text.as_bytes().iter().all(u8::is_ascii_digit) {
        let seconds = text.parse::<u64>().ok()?;
        return seconds.checked_mul(SECOND);
    }
    text = text.strip_prefix('+').unwrap_or(text);
    let mut ns = 0u128;
    while !text.is_empty() {
        let end = text.find(|c: char| !c.is_ascii_digit() && c != '.')?;
        let (n, tail) = text.split_at(end);
        let (whole, frac) = n.split_once('.').unwrap_or((n, ""));
        if whole.is_empty() && frac.is_empty() {
            return None;
        }
        let whole = if whole.is_empty() {
            0
        } else {
            whole.parse::<u64>().ok()?
        };
        if !frac.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let (unit, scale) = [
            ("ns", 1u64),
            ("µs", 1000),
            ("μs", 1000),
            ("us", 1000),
            ("ms", 1_000_000),
            ("s", SECOND),
            ("m", 60 * SECOND),
            ("h", 3600 * SECOND),
        ]
        .into_iter()
        .find(|(unit, _)| tail.starts_with(unit))?;
        text = &tail[unit.len()..];
        let frac = &frac[..frac.len().min(18)];
        let f = if frac.is_empty() {
            0
        } else {
            frac.parse::<u64>().ok()?
        };
        ns += u128::from(whole) * u128::from(scale)
            + u128::from(f) * u128::from(scale) / 10u128.pow(frac.len() as u32);
        if ns > i64::MAX as u128 {
            return None;
        }
    }
    Some(ns as u64 / SECOND * SECOND)
}
pub(crate) fn parse(value: Option<&str>, enabled: bool) -> Answer<u64> {
    let Some(s) = value.filter(|s| !s.is_empty()) else {
        return Ok(0);
    };
    let time = if s.eq_ignore_ascii_case("never") {
        u64::MAX
    } else {
        duration(s)
            .filter(|n| *n >= SECOND)
            .ok_or_else(|| err(400, 10165, "invalid per-message TTL"))?
    };
    if !enabled {
        return Err(err(400, 10166, "per-message TTL is disabled"));
    }
    Ok(time)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ttl_syntax() {
        for (text, secs) in [
            ("1", 1),
            ("1.99s", 1),
            ("1000ms", 1),
            ("1m2.3s", 62),
            ("1h2m3s", 3723),
            ("1s250ms", 1),
        ] {
            assert_eq!(parse(Some(text), true).unwrap(), secs * SECOND);
        }
        for text in ["0", "0s", "-1", "bad", "500ms", "1s1", "1..2s"] {
            assert_eq!(parse(Some(text), true).unwrap_err()["err_code"], 10165);
        }
        assert_eq!(parse(Some("NeVeR"), true).unwrap(), u64::MAX);
        assert_eq!(parse(Some("1s"), false).unwrap_err()["err_code"], 10166);
    }
}
