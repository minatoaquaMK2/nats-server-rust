// Copyright 2013-2026 The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: canonical digest byte representation in Rust.

use crate::{Map, Value};
use std::fmt::{self, Write};

/// Encode the **unfiltered** map as the byte stream to hash with SHA-256 for
/// the Go server's "sha256:<hex>" config digest. Includes a trailing LF.
/// The bytes contain the actual configuration (including expanded variables)
/// and must not be logged. Fails on non-finite floats constructed by callers.
pub fn digest_input(map: &Map) -> Result<Vec<u8>, fmt::Error> {
    let mut out = String::new();
    object(&mut out, map)?;
    out.push('\n');
    Ok(out.into_bytes())
}

fn object(out: &mut String, map: &Map) -> fmt::Result {
    out.push('{');
    for (i, (k, v)) in map.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        string(out, k)?;
        out.push(':');
        value(out, v)?;
    }
    out.push('}');
    Ok(())
}
fn string(out: &mut String, s: &str) -> fmt::Result {
    out.push('"');
    text(out, s)?;
    out.push('"');
    Ok(())
}
fn text(out: &mut String, s: &str) -> fmt::Result {
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\0'..='\x1f' | '&' | '<' | '>' | '\u{2028}' | '\u{2029}' => {
                write!(out, "\\u{:04x}", c as u32)?
            }
            _ => out.push(c),
        }
    }
    Ok(())
}
fn bytes(out: &mut String, bytes: &[u8]) -> fmt::Result {
    out.push('"');
    for chunk in bytes.utf8_chunks() {
        text(out, chunk.valid())?;
        for _ in chunk.invalid() {
            out.push(char::REPLACEMENT_CHARACTER);
        }
    }
    out.push('"');
    Ok(())
}
fn value(out: &mut String, v: &Value) -> fmt::Result {
    match v {
        Value::Map(m) => object(out, m),
        Value::String(s) | Value::DateTime(s) => string(out, s),
        Value::Bytes(b) => bytes(out, b),
        Value::Integer(n) => write!(out, "{n}"),
        Value::Bool(n) => write!(out, "{n}"),
        Value::Float(n) => {
            if !n.is_finite() {
                return Err(fmt::Error);
            }
            if *n != 0.0 && !(1e-6..1e21).contains(&n.abs()) {
                let txt = format!("{n:e}");
                let (mantissa, exponent) = txt.split_once('e').ok_or(fmt::Error)?;
                write!(
                    out,
                    "{mantissa}e{}{exponent}",
                    if exponent.starts_with('-') { "" } else { "+" }
                )
            } else {
                write!(out, "{n}")
            }
        }
        Value::Array(a) => {
            out.push('[');
            for (i, v) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                value(out, v)?;
            }
            out.push(']');
            Ok(())
        }
    }
}
