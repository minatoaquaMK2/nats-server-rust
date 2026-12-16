// Copyright 2013-2024 The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: UTF-8 Rust lexer based on the NATS configuration language.

use crate::Error;
use std::path::Path;

#[derive(Clone, Copy)]
pub(crate) struct Loc {
    pub line: usize,
    pub pos: usize,
}

pub(crate) enum Word {
    Bare(String),
    Literal(String),
    Bytes(Vec<u8>),
}

pub(crate) enum Key {
    Name(String, Loc),
    Include(String),
}

/// Comment recognition depends on grammar state. In particular, '//' within
/// an unquoted URL or '#' within a word must never start a comment.
pub(crate) struct Lexer<'s> {
    pub path: &'s Path,
    source: &'s str,
    offset: usize,
    line: usize,
    last_lf: usize,
}

impl<'s> Lexer<'s> {
    pub fn new(source: &'s str, path: &'s Path) -> Self {
        Self {
            source,
            path,
            offset: 0,
            line: 1,
            last_lf: 0,
        }
    }
    pub fn loc(&self) -> Loc {
        Loc {
            line: self.line,
            pos: self.offset - self.last_lf,
        }
    }
    pub fn error(&self, message: impl Into<String>) -> Error {
        Error {
            source_file: self.path.into(),
            line: self.line,
            position: self.loc().pos,
            message: message.into(),
        }
    }
    fn rest(&self) -> &'s str {
        &self.source[self.offset..]
    }
    pub fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }
    pub fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        if c == '\n' {
            self.last_lf = self.offset;
            self.line += 1;
        }
        self.offset += c.len_utf8();
        Some(c)
    }
    pub fn take(&mut self, c: char) -> bool {
        if self.peek() == Some(c) {
            self.bump();
            true
        } else {
            false
        }
    }
    fn consume_while(&mut self, predicate: impl Fn(char) -> bool) -> &'s str {
        let start = self.offset;
        while self.peek().is_some_and(&predicate) {
            self.bump();
        }
        &self.source[start..self.offset]
    }
    fn horizontal(&mut self) {
        self.consume_while(|c| matches!(c, ' ' | '\t'));
    }
    fn comment(&mut self) -> bool {
        if self.rest().starts_with('#') || self.rest().starts_with("//") {
            self.consume_while(|c| c != '\n');
            true
        } else {
            false
        }
    }
    pub fn between_entries(&mut self) {
        loop {
            self.consume_while(char::is_whitespace);
            if !self.comment() {
                break;
            }
        }
    }
    pub fn separator(&mut self, end: char) -> Result<(), Error> {
        self.horizontal();
        if self.comment()
            || self.peek().is_none()
            || self.peek() == Some(end)
            || self.take(',')
            || (end != ']' && self.take(';'))
            || self.take('\n')
            || self.take('\r')
        {
            return Ok(());
        }
        Err(self.error(if end == ']' {
            "expected comma, newline or end of array"
        } else {
            "expected comma, semicolon, newline or end of map"
        }))
    }
    pub fn key(&mut self, top: bool) -> Result<Key, Error> {
        let Some(first) = self.peek() else {
            return Err(self.error("expected key"));
        };
        let (name, loc) = if matches!(first, '"' | '\'') {
            self.bump();
            let loc = self.loc();
            (self.raw_quote(first)?, loc)
        } else {
            if matches!(first, ':' | '=' | ']' | '}' | ';' | ',') {
                return Err(self.error("expected map key"));
            }
            let loc = self.loc();
            let name = self.consume_while(|c| !c.is_whitespace() && !matches!(c, ':' | '='));
            if name.eq_ignore_ascii_case("include") && self.peek().is_some_and(char::is_whitespace)
            {
                self.horizontal();
                return self.include().map(Key::Include);
            }
            (name.to_owned(), loc)
        };
        self.consume_while(char::is_whitespace);
        if self.take(':') || self.take('=') {
            if top {
                self.horizontal();
            } else {
                self.consume_while(char::is_whitespace);
            }
        }
        Ok(Key::Name(name, loc))
    }
    fn include(&mut self) -> Result<String, Error> {
        let name = match self.peek() {
            Some(q @ ('"' | '\'')) => {
                self.bump();
                self.raw_quote(q)?
            }
            None | Some('-' | '0'..='9' | '\\' | '[' | '{' | '(' | '\n' | '\r') => {
                return Err(self.error("expected include path"))
            }
            _ => {
                let path = self
                    .consume_while(|c| !matches!(c, ' ' | '\t' | '\n' | '\r' | ';' | '}' | '\''));
                self.take('\'');
                path.to_owned()
            }
        };
        if name.is_empty() {
            return Err(self.error("empty include path"));
        }
        Ok(name)
    }
    fn raw_quote(&mut self, q: char) -> Result<String, Error> {
        let text = self.consume_while(|c| c != q);
        if !self.take(q) {
            return Err(self.error("unexpected EOF in quoted string"));
        }
        Ok(text.to_owned())
    }
    fn block(&mut self) -> Result<String, Error> {
        let start = self.offset;
        while let Some(c) = self.bump() {
            if c == '\n'
                && (self.rest() == ")"
                    || self.rest().starts_with(")\n")
                    || self.rest().starts_with(")\r\n"))
            {
                let text = &self.source[start..self.offset];
                self.bump();
                return Ok(text.to_owned());
            }
        }
        Err(self.error("unexpected EOF in block string"))
    }
    pub fn word(&mut self) -> Result<Word, Error> {
        if self.take('\'') {
            return Ok(Word::Literal(self.raw_quote('\'')?));
        }
        if self.take('(') {
            return Ok(Word::Literal(self.block()?));
        }
        let quoted = self.take('"');
        let start = self.offset;
        let mut bytes = Vec::new();
        let mut escaped = false;
        loop {
            let part = self.consume_while(|c| {
                c != '\\'
                    && if quoted {
                        c != '"'
                    } else {
                        !matches!(c, '\n' | '\r' | ' ' | '\t' | ',' | ';' | ']' | '}' | '\'')
                    }
            });
            bytes.extend_from_slice(part.as_bytes());
            if !self.take('\\') {
                break;
            }
            escaped = true;
            bytes.push(match self.bump() {
                Some('n') => b'\n',
                Some('t') => b'\t',
                Some('r') => b'\r',
                Some('"') => b'"',
                Some('\\') => b'\\',
                Some('x') => self.hex()? * 16 + self.hex()?,
                _ => return Err(self.error("invalid escape sequence")),
            });
        }
        let mut literal = quoted || escaped;
        if quoted {
            if !self.take('"') {
                return Err(self.error("unexpected EOF in double-quoted string"));
            }
        } else {
            if start == self.offset {
                return Err(self.error("expected value"));
            }
            if self.take('\'') {
                literal = true;
            }
        }
        Ok(match String::from_utf8(bytes) {
            Ok(s) if literal => Word::Literal(s),
            Ok(s) => Word::Bare(s),
            Err(e) => Word::Bytes(e.into_bytes()),
        })
    }
    fn hex(&mut self) -> Result<u8, Error> {
        self.bump()
            .and_then(|c| c.to_digit(16))
            .map(|n| n as u8)
            .ok_or_else(|| self.error("expected two hexadecimal digits after \\x"))
    }
}
