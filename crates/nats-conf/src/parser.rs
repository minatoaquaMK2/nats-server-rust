// Copyright 2013-2026 The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: recursive descent in Rust, separate scope and source trees,
// checked arithmetic, bounded input, include/variable expansion and nesting.

use crate::lexer::{Key, Lexer, Loc, Word};
use crate::{scalar, Checked, Children, Error, Token, Value};
use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

const MAX_DEPTH: usize = 64;
const MAX_FILES: usize = 4096;
const INPUT_LIMIT: usize = 64 * 1024 * 1024;
const VALUE_BUDGET: usize = 128 * 1024 * 1024;
const NODE_COST: usize = 256;

pub(crate) struct Context<'a> {
    lookup: &'a dyn Fn(&str) -> Option<String>,
    files: HashSet<PathBuf>,
    variables: HashSet<String>,
    opened: usize,
    bytes_left: usize,
    budget: usize,
    unique_if: &'a [&'a str],
    marker_seen: bool,
    duplicate: bool,
}

impl<'a> Context<'a> {
    pub fn new(lookup: &'a dyn Fn(&str) -> Option<String>) -> Self {
        Self {
            lookup,
            files: HashSet::new(),
            variables: HashSet::new(),
            opened: 0,
            bytes_left: INPUT_LIMIT,
            budget: VALUE_BUDGET,
            unique_if: &[],
            marker_seen: false,
            duplicate: false,
        }
    }
    pub fn guarded_file(mut self, path: &Path, markers: &'a [&'a str]) -> Result<Checked, Error> {
        self.unique_if = markers;
        let parsed = self.file(path, 0)?;
        if self.marker_seen && self.duplicate {
            return Err(Lexer::new("", path).error(&format!(
                "duplicate configuration fields with {}",
                markers.join(" or ")
            )));
        }
        Ok(parsed)
    }

    pub fn file(&mut self, path: &Path, depth: usize) -> Result<Checked, Error> {
        let err = |message: &str| Lexer::new("", path).error(message);
        if self.opened >= MAX_FILES {
            return Err(err("too many configuration files"));
        }
        if depth >= MAX_DEPTH {
            return Err(err("configuration nesting too deep"));
        }
        let io_err = |e: std::io::Error| err(&format!("error opening config file: {e}"));
        let identity = path.canonicalize().map_err(io_err)?;
        if !self.files.insert(identity.clone()) {
            return Err(err("include cycle"));
        }
        self.opened += 1;
        let mut data = String::new();
        fs::File::open(path)
            .map_err(io_err)?
            .take((self.bytes_left + 1) as u64)
            .read_to_string(&mut data)
            .map_err(io_err)?;
        let result = self.text(&data, path, depth);
        self.files.remove(&identity);
        result
    }
    pub fn text(&mut self, data: &str, path: &Path, depth: usize) -> Result<Checked, Error> {
        let lex = Lexer::new(data, path);
        if depth >= MAX_DEPTH {
            return Err(lex.error("configuration nesting too deep"));
        }
        self.bytes_left = self
            .bytes_left
            .checked_sub(data.len())
            .ok_or_else(|| lex.error("configuration input too large"))?;
        Parser {
            lex,
            ctx: self,
            scopes: Vec::new(),
        }
        .map(depth, true)
    }
    fn charge(&mut self, weight: usize, lex: &Lexer<'_>) -> Result<(), Error> {
        self.budget = self
            .budget
            .checked_sub(weight)
            .ok_or_else(|| lex.error("configuration expansion too large"))?;
        Ok(())
    }
}

struct Parser<'s, 'c, 'a> {
    lex: Lexer<'s>,
    ctx: &'c mut Context<'a>,
    // Only maps create variable scopes; array values can see all containing maps.
    scopes: Vec<Checked>,
}

impl Parser<'_, '_, '_> {
    fn map(&mut self, depth: usize, top: bool) -> Result<Checked, Error> {
        self.scopes.push(Checked::default());
        let mut wrappers = 0;
        loop {
            self.lex.between_entries();
            if self.lex.peek().is_none() {
                if !top || wrappers != 0 {
                    return Err(self.lex.error("unexpected EOF in map"));
                }
                break;
            }
            if top && self.lex.take('{') {
                wrappers += 1;
                if wrappers + depth > MAX_DEPTH {
                    return Err(self.lex.error("configuration nesting too deep"));
                }
                continue;
            }
            if self.lex.take('}') {
                if !top {
                    break;
                }
                if wrappers > 0 {
                    wrappers -= 1;
                    if wrappers > 0 {
                        self.lex.separator('}')?;
                    }
                    continue;
                }
                // Legacy JSON-like configs may have a final closing brace.
                self.lex.between_entries();
                if self.lex.peek().is_some() {
                    return Err(self.lex.error("unexpected closing brace"));
                }
                break;
            }
            match self.lex.key(top)? {
                Key::Include(name) => {
                    let base = self.lex.path.parent().unwrap_or_else(|| Path::new(""));
                    // Go filepath.Join anchors later slash-prefixed components too.
                    let path = base.join(name.trim_start_matches('/'));
                    let inc = self
                        .ctx
                        .file(&path, depth + 1)
                        .map_err(|e| self.lex.error(format!("error parsing include file: {e}")))?;
                    let scope = self.scopes.last_mut().expect("map scope");
                    if !self.ctx.unique_if.is_empty() {
                        self.ctx.duplicate |=
                            inc.values.keys().any(|k| scope.values.contains_key(k));
                    }
                    scope.values.extend(inc.values);
                    scope.tokens.extend(inc.tokens);
                }
                Key::Name(key, loc) => {
                    let (value, mut token) = self.value(depth + 1, loc)?;
                    self.ctx.charge(key.len() * 2, &self.lex)?;
                    token.weight += key.len() * 2;
                    let scope = self.scopes.last_mut().expect("map scope");
                    scope.tokens.insert(key.clone(), token);
                    self.ctx.marker_seen |= self.ctx.unique_if.iter().any(|m| {
                        key.eq_ignore_ascii_case(m)
                            || m.split_once('.').is_some_and(|(parent, child)| {
                                top && key.eq_ignore_ascii_case(parent)
                                    && matches!(&value, Value::Map(fields)
                                            if fields.keys().any(|k| k.eq_ignore_ascii_case(child)))
                            })
                    });
                    self.ctx.duplicate |= scope.values.insert(key, value).is_some();
                }
            }
            self.lex.separator('}')?;
        }
        Ok(self.scopes.pop().expect("map scope"))
    }

    fn array(&mut self, depth: usize) -> Result<(Value, Children), Error> {
        let mut values = Vec::new();
        let mut tokens = Vec::new();
        loop {
            self.lex.between_entries();
            if self.lex.take(']') {
                break;
            }
            if self.lex.peek().is_none() {
                return Err(self.lex.error("unexpected EOF in array"));
            }
            let (v, t) = self.value(depth + 1, self.lex.loc())?;
            values.push(v);
            tokens.push(t);
            self.lex.separator(']')?;
        }
        Ok((Value::Array(values), Children::Array(tokens)))
    }

    fn value(&mut self, depth: usize, loc: Loc) -> Result<(Value, Token), Error> {
        if depth >= MAX_DEPTH {
            return Err(self.lex.error("configuration nesting too deep"));
        }
        let (value, children) = if self.lex.take('{') {
            let map = self.map(depth, false)?;
            (Value::Map(map.values), Children::Map(map.tokens))
        } else if self.lex.take('[') {
            self.array(depth)?
        } else {
            let value = match self.lex.word()? {
                Word::Bytes(b) => Value::Bytes(b),
                Word::Literal(s) => Value::String(s),
                Word::Bare(s) if s.starts_with("$2a$") => Value::String(s),
                Word::Bare(s) if s.starts_with('$') => return self.variable(&s[1..], depth, loc),
                Word::Bare(s) => scalar::classify(s).map_err(|e| self.lex.error(e))?,
            };
            (value, Children::Scalar)
        };
        let mut weight = NODE_COST
            + self.lex.path.as_os_str().len()
            + match &value {
                Value::String(s) | Value::DateTime(s) => s.len(),
                Value::Bytes(b) => b.len(),
                _ => 0,
            };
        self.ctx.charge(weight, &self.lex)?;
        let mut height = 1;
        let mut child = |t: &Token| {
            weight += t.weight;
            height = height.max(1 + t.height);
        };
        match &children {
            Children::Map(m) => m.values().for_each(&mut child),
            Children::Array(a) => a.iter().for_each(&mut child),
            Children::Scalar => {}
        }
        Ok((
            value,
            Token {
                source_file: self.lex.path.into(),
                line: loc.line,
                position: loc.pos,
                used_variable: false,
                children,
                weight,
                height,
            },
        ))
    }

    fn variable(&mut self, name: &str, depth: usize, loc: Loc) -> Result<(Value, Token), Error> {
        if name.is_empty() || name.contains('\0') {
            return Err(self.lex.error("invalid variable name"));
        }
        let mut found = None;
        for scope in self.scopes.iter_mut().rev() {
            if let Some(t) = scope.tokens.get_mut(name) {
                t.used_variable = true;
                if depth + t.height > MAX_DEPTH {
                    return Err(self.lex.error("variable expansion too deep"));
                }
                self.ctx
                    .charge(t.weight + self.lex.path.as_os_str().len(), &self.lex)?;
                found = Some((scope.values[name].clone(), t.clone()));
                break;
            }
        }
        let (v, mut t) = match found {
            Some(pair) => pair,
            None => {
                if !self.ctx.variables.insert(name.to_owned()) {
                    return Err(self.lex.error("environment variable reference cycle"));
                }
                let input = (self.ctx.lookup)(name).ok_or_else(|| {
                    self.lex
                        .error(format!("variable reference for '{name}' can not be found"))
                })?;
                let mut env = self
                    .ctx
                    .text(&format!("pk={input}"), Path::new(""), depth)
                    .map_err(|e| {
                        self.lex.error(format!(
                            "variable reference for '{name}' could not be parsed: {}",
                            e.message
                        ))
                    })?;
                self.ctx.variables.remove(name);
                let Some(pair) = env.values.remove("pk").zip(env.tokens.remove("pk")) else {
                    return Err(self.lex.error("missing environment value"));
                };
                self.ctx
                    .charge(self.lex.path.as_os_str().len(), &self.lex)?;
                pair
            }
        };
        t.weight += self.lex.path.as_os_str().len();
        t.line = loc.line;
        t.position = loc.pos;
        t.source_file = self.lex.path.into();
        t.used_variable = false;
        Ok((v, t))
    }
}
