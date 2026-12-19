// Copyright 2013-2026 The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: native Rust implementation of the NATS configuration language.
// Reference: nats-io/nats-server v2.15.4, conf/{lex,parse}.go.

//! Native NATS configuration file parser. Parsing is separate from validation of
//! server options: unknown options must still be rejected by the consumer.
//!
//! Includes are local files, relative to the file containing the include. Bare
//! variables resolve against earlier keys, then the environment. For controlled
//! environment lookups use [parse_with_env] or [parse_file_with_env].
//!
//!     let parsed = nats_conf::parse("limit = 2MiB\nmax_payload: $limit")?;
//!     assert_eq!(parsed["max_payload"], nats_conf::Value::Integer(2 << 20));
//!     # Ok::<(), nats_conf::Error>(())

#![forbid(unsafe_code)]

mod canonical;
pub use canonical::digest_input;
mod lexer;
mod parser;
mod scalar;

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

pub type Map = BTreeMap<String, Value>;
pub type Tokens = BTreeMap<String, Token>;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    String(String),
    /// Hexadecimal escapes that don't form UTF-8. Never decoded lossily.
    Bytes(Vec<u8>),
    Integer(i64),
    Float(f64),
    Bool(bool),
    /// Gregorian date/time in YYYY-MM-DDTHH:MM:SSZ form.
    DateTime(String),
    Map(Map),
    Array(Vec<Value>),
}

/// Parallel token tree. Position is the byte offset from the last line feed,
/// or from the beginning of the input for the first line, as in the Go lexer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub source_file: PathBuf,
    pub line: usize,
    pub position: usize,
    pub used_variable: bool,
    pub children: Children,
    // Bound expansion across variables, includes and environment values.
    weight: usize,
    height: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Children {
    Scalar,
    Map(Tokens),
    Array(Vec<Token>),
}

/// The same values returned by [parse], with source information for each entry.
#[derive(Default, Debug, Clone, PartialEq)]
pub struct Checked {
    pub values: Map,
    pub tokens: Tokens,
}

impl Checked {
    /// Drop referenced variables *only* if their names are unknown to the
    /// caller. An option such as 'port' remains meaningful even when referenced
    /// later by another field. Unused unknown keys are retained for validation.
    /// Use [Checked::tokens] directly when key validity is context dependent.
    pub fn into_effective_map(mut self, is_option: impl Fn(&str) -> bool) -> Map {
        fn clean_map(map: &mut Map, tokens: &Tokens, known: &impl Fn(&str) -> bool) {
            map.retain(|key, val| {
                let Some(token) = tokens.get(key) else {
                    return true;
                };
                if token.used_variable && !known(key) {
                    return false;
                }
                clean(val, token, known);
                true
            });
        }
        fn clean(val: &mut Value, token: &Token, known: &impl Fn(&str) -> bool) {
            match (val, &token.children) {
                (Value::Map(v), Children::Map(t)) => clean_map(v, t, known),
                (Value::Array(v), Children::Array(t)) => {
                    for (val, token) in v.iter_mut().zip(t) {
                        clean(val, token, known)
                    }
                }
                _ => {}
            }
        }
        clean_map(&mut self.values, &self.tokens, &is_option);
        self.values
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub source_file: PathBuf,
    pub line: usize,
    pub position: usize,
    pub message: String,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = if self.source_file.as_os_str().is_empty() {
            "<config>".into()
        } else {
            self.source_file.to_string_lossy()
        };
        write!(
            f,
            "{}:{}:{}: {}",
            name, self.line, self.position, self.message
        )
    }
}
impl std::error::Error for Error {}

pub fn parse(data: &str) -> Result<Map, Error> {
    parse_with_checks(data).map(|c| c.values)
}
pub fn parse_file(path: impl AsRef<Path>) -> Result<Map, Error> {
    parse_file_with_checks(path).map(|c| c.values)
}
pub fn parse_with_checks(data: &str) -> Result<Checked, Error> {
    parse_with_env(data, |key| std::env::var(key).ok())
}
pub fn parse_file_with_checks(path: impl AsRef<Path>) -> Result<Checked, Error> {
    parse_file_with_env(path, |key| std::env::var(key).ok())
}
/// Preserve normal override semantics unless the named option occurs anywhere
/// in the input. In that case reject duplicate definitions in any one map,
/// including those introduced by includes. Tracking the original input avoids
/// losing the marker itself when a later map replaces the first.
pub fn parse_file_with_unique_keys_if(
    path: impl AsRef<Path>,
    marker: &str,
) -> Result<Checked, Error> {
    parse_file_with_unique_keys_if_any(path, &[marker])
}

/// As above, guarding against any of a set of options. A marker of the
/// form `parent.child` also matches the child in a file's top-level parent map.
pub fn parse_file_with_unique_keys_if_any(
    path: impl AsRef<Path>,
    markers: &[&str],
) -> Result<Checked, Error> {
    parser::Context::new(&|key| std::env::var(key).ok()).guarded_file(path.as_ref(), markers)
}

pub fn parse_with_env(
    data: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Checked, Error> {
    parser::Context::new(&lookup).text(data, Path::new(""), 0)
}
pub fn parse_file_with_env(
    path: impl AsRef<Path>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Checked, Error> {
    parser::Context::new(&lookup).file(path.as_ref(), 0)
}
