// Copyright 2013-2026 The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: native Rust value classification based on conf/{lex,parse}.go.

use crate::Value;

/// Classify only bare tokens. Quoted and escaped text is never reinterpreted.
pub(crate) fn classify(s: String) -> Result<Value, &'static str> {
    if ["yes", "true", "on"]
        .iter()
        .any(|v| s.eq_ignore_ascii_case(v))
    {
        return Ok(Value::Bool(true));
    }
    if ["no", "false", "off"]
        .iter()
        .any(|v| s.eq_ignore_ascii_case(v))
    {
        return Ok(Value::Bool(false));
    }

    let negative = s.starts_with('-');
    let unsigned = s.strip_prefix('-').unwrap_or(&s);
    if unsigned.starts_with('.') {
        return Err("floats must start with a digit");
    }
    let digits = unsigned.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        if negative {
            return Err("expected digit after minus sign");
        }
        return Ok(Value::String(s));
    }
    let rest = &unsigned[digits..];
    if !negative && rest.starts_with('-') {
        if !valid_zulu(&s) {
            return Err("expected YYYY-MM-DDTHH:MM:SSZ");
        }
        return Ok(Value::DateTime(s));
    }
    if let Some(frac) = rest.strip_prefix('.') {
        let decimals = frac.bytes().take_while(u8::is_ascii_digit).count();
        if decimals == 0 {
            return Err("floats must have a digit after the decimal point");
        }
        let tail = &frac[decimals..];
        if tail.starts_with('.')
            && tail
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'.' | b':' | b'-'))
        {
            return Ok(Value::String(s));
        }
        if !tail.is_empty() {
            return Err("unexpected characters after float");
        }
        let n = s.parse::<f64>().map_err(|_| "invalid float")?;
        if !n.is_finite() {
            return Err("float out of range");
        }
        return Ok(Value::Float(n));
    }

    let multiplier = if rest.is_empty() {
        1
    } else if let Some(index) = b"kmgtpe"
        .iter()
        .position(|c| c.eq_ignore_ascii_case(&rest.as_bytes()[0]))
    {
        let base: i64 = match rest[1..].to_ascii_lowercase().as_str() {
            "" => 1000,
            "b" | "i" | "ib" => 1024,
            // Strings beginning with digits, e.g. "8m4dwr", are not sizes.
            _ => return Ok(Value::String(s)),
        };
        base.pow(1 + index as u32)
    } else if negative {
        return Err("unexpected characters after negative integer");
    } else {
        return Ok(Value::String(s));
    };
    s[..s.len() - rest.len()]
        .parse::<i64>()
        .ok()
        .and_then(|n| n.checked_mul(multiplier))
        .map(Value::Integer)
        .ok_or("integer out of range")
}

fn valid_zulu(s: &str) -> bool {
    let pattern = b"0000-00-00T00:00:00Z";
    if s.len() != pattern.len()
        || !s.bytes().zip(pattern).all(|(b, &p)| {
            if p == b'0' {
                b.is_ascii_digit()
            } else {
                b == p
            }
        })
    {
        return false;
    }
    let number = |a: usize, b: usize| {
        s[a..b]
            .bytes()
            .fold(0_u32, |n, b| n * 10 + (b - b'0') as u32)
    };
    let year = number(0, 4);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match number(5, 7) {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&number(8, 10))
        && number(11, 13) < 24
        && number(14, 16) < 60
        && number(17, 19) < 60
}
