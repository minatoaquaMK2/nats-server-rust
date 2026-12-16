// SPDX-License-Identifier: Apache-2.0
//! Stream ingress subject transform: literals, positional tokens and a tail.
//! Extended transform functions are rejected unless implemented here.
use crate::{config, err, subject, Answer, Value};

fn invalid() -> Value {
    err(400, 10156, "stream transform: invalid subject")
}

fn capture(token: &str) -> Option<usize> {
    let n = token
        .strip_prefix('$')
        .or_else(|| token.strip_prefix("{{wildcard(")?.strip_suffix(")}}"))?;
    n.parse::<usize>().ok()?.checked_sub(1)
}
pub fn validate(cfg: &Value) -> Answer<()> {
    config::only(cfg, &["src", "dest"])?;
    let src = cfg["src"].as_str().ok_or_else(invalid)?;
    let dest = cfg["dest"].as_str().ok_or_else(invalid)?;
    if !subject::valid(src) || !subject::valid(dest) || src.ends_with('>') != dest.ends_with('>') {
        return Err(invalid());
    }
    let n = src.split('.').filter(|s| *s == "*").count();
    for token in dest.split('.') {
        if let Some(i) = capture(token) {
            if i >= n {
                return Err(invalid());
            }
        } else if token == "*"
            || token.contains("{{")
            || token.contains("}}")
            || token
                .strip_prefix('$')
                .is_some_and(|s| s.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(invalid());
        }
    }
    Ok(())
}
pub fn apply(cfg: &Value, input: &str) -> Option<String> {
    let src = cfg["src"].as_str()?;
    if !subject::matches(src, input) {
        return None;
    }
    let mut captures = Vec::new();
    let mut parts = input.split('.');
    for token in src.split('.') {
        if token == ">" {
            break;
        }
        let part = parts.next()?;
        if token == "*" {
            captures.push(part);
        }
    }
    let tail = parts.collect::<Vec<_>>().join(".");
    let mut result = Vec::new();
    for token in cfg["dest"].as_str()?.split('.') {
        if token == ">" {
            result.push(tail.as_str());
        } else if let Some(index) = capture(token) {
            result.push(*captures.get(index)?);
        } else {
            result.push(token);
        }
    }
    Some(result.join("."))
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn subject_rewrite() {
        let cfg = json!({"src":"events.*.*.>","dest":"archive.$2.{{wildcard(1)}}.>"});
        validate(&cfg).unwrap();
        assert_eq!(
            apply(&cfg, "events.a.b.c.d").as_deref(),
            Some("archive.b.a.c.d")
        );
        assert!(apply(&cfg, "events.a.b").is_none());
        for dest in [
            "archive.$3.>",
            "archive.$0.>",
            "archive.*.>",
            "archive.{{unknown(1)}}.>",
            "archive",
        ] {
            assert!(validate(&json!({"src":"events.*.*.>","dest":dest})).is_err());
        }
    }
}
