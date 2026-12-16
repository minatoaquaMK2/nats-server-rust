//! Strict conversion helpers shared by the server and protocol option readers.
use nats_conf::{Map, Value as V};
use std::time::Duration;
pub type Res<T> = Result<T, String>;
pub fn check(m: &Map, known: &[&str]) -> Res<()> {
    let mut seen = std::collections::BTreeSet::new();
    for key in m.keys() {
        if !seen.insert(key.to_ascii_lowercase()) {
            return Err(format!("duplicate field {key:?}"));
        }

        if !known.iter().any(|k| k.eq_ignore_ascii_case(key)) {
            return Err(format!("unknown or unsupported field {key:?}"));
        }
    }
    Ok(())
}
pub fn field<'a>(m: &'a Map, names: &[&str]) -> Option<&'a V> {
    m.iter()
        .find(|(k, _)| names.iter().any(|n| k.eq_ignore_ascii_case(n)))
        .map(|(_, v)| v)
}
pub fn object(v: &V) -> Res<&Map> {
    if let V::Map(m) = v {
        Ok(m)
    } else {
        Err("expected an object".into())
    }
}
pub fn array(v: &V) -> Res<&[V]> {
    if let V::Array(a) = v {
        Ok(a)
    } else {
        Err("expected an array".into())
    }
}
pub fn text(v: &V) -> Res<String> {
    match v {
        V::String(s) => Ok(s.clone()),
        V::Integer(n) => Ok(n.to_string()),
        _ => Err("expected a string".into()),
    }
}
pub fn required(m: &Map, names: &[&str]) -> Res<String> {
    text(field(m, names).ok_or_else(|| format!("missing {}", names[0]))?)
}
pub fn strings(v: &V) -> Res<Vec<String>> {
    if let V::Array(a) = v {
        a.iter().map(text).collect()
    } else {
        Ok(vec![text(v)?])
    }
}
pub fn boolean(v: &V) -> Res<bool> {
    match v {
        V::Bool(b) => Ok(*b),
        V::String(s) => match s.to_ascii_lowercase().as_str() {
            "enabled" | "on" | "true" | "yes" => Ok(true),
            "disabled" | "off" | "false" | "no" => Ok(false),
            _ => Err("invalid boolean".into()),
        },
        _ => Err("expected a boolean".into()),
    }
}
pub fn number(v: &V) -> Res<usize> {
    match v {
        V::Integer(n) => usize::try_from(*n).map_err(|_| "expected a positive number".into()),
        _ => Err("expected an integer".into()),
    }
}
pub fn duration(v: &V) -> Res<Duration> {
    let invalid = "invalid duration".to_owned();
    let d = match v {
        V::Integer(n) => Duration::from_secs(u64::try_from(*n).map_err(|_| invalid.clone())?),
        V::Float(f) => Duration::try_from_secs_f64(*f).map_err(|_| invalid.clone())?,
        V::String(s) => humantime::parse_duration(s).map_err(|_| invalid.clone())?,
        _ => return Err(invalid),
    };
    if d.is_zero() || std::time::Instant::now().checked_add(d).is_none() {
        return Err(invalid);
    }
    Ok(d)
}
