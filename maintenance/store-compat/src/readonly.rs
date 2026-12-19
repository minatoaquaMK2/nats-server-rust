// SPDX-License-Identifier: Apache-2.0
//! Read-only view over a cleanly stopped Go v2.15.4 single-stream store.

mod acknowledged;

use crate::import::{read_messages, read_metadata, stream_name};
use crate::io::Reader;
use crate::{
    format, Error, ImportedStream, Limits, Message, Result, StreamState, SNAPSHOT_FORMAT,
    UPSTREAM_REVISION,
};
use serde::Deserialize;
use std::path::{Component, Path, PathBuf};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

/// An immutable, fully validated in-memory view. No engine, writer,
/// lock file or destination path is involved. Use only a trusted, quiescent
/// copy. Metadata checks cannot make a concurrently changing directory safe.
pub struct ReadOnlyFileStore {
    stream: ImportedStream,
}

impl ReadOnlyFileStore {
    /// Open the Go server's -sd root, containing only jetstream/$G/streams/NAME.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_limits(root, Limits::default())
    }

    /// Caller limits can lower the built-in bounds. Consumers are never allowed.
    pub fn open_with_limits(root: impl AsRef<Path>, limits: Limits) -> Result<Self> {
        Self::read(root.as_ref(), limits, None)
    }

    /// Require a single default pull durable. The expected name and nonzero
    /// ACK floor come from the stopped operator checkpoint, never from o.dat.
    pub fn open_acknowledged(
        root: impl AsRef<Path>,
        limits: Limits,
        name: &str,
        floor: u64,
    ) -> Result<Self> {
        if limits.max_consumers == 0 {
            return Err(Error::Limit("consumers"));
        }
        Self::read(root.as_ref(), limits, Some((name, floor)))
    }

    fn read(root: &Path, mut limits: Limits, expected: Option<(&str, u64)>) -> Result<Self> {
        let cap = Limits::default();
        limits.max_records = limits.max_records.min(cap.max_records);
        limits.max_blocks = limits.max_blocks.min(cap.max_blocks);
        limits.max_block_bytes = limits.max_block_bytes.min(cap.max_block_bytes);
        let mut reader = Reader::for_store(limits.max_input_bytes.min(cap.max_input_bytes));
        if root.components().any(|p| p == Component::ParentDir) {
            return Err(Error::Unsupported("parent traversal in store path"));
        }
        // Strip a trailing slash or "." before checking the root itself.
        let mut path: PathBuf = root.components().collect();
        reader.check_ancestors(&path)?;
        for expected in ["jetstream", "$G", "streams"] {
            let child = only_directory(&mut reader, &path)?;
            if child != expected {
                return Err(Error::Unsupported("expected standalone Go -sd layout"));
            }
            path.push(child);
        }
        path.push(only_directory(&mut reader, &path)?);
        let name = stream_name(&mut reader, &path)?;
        if expected.is_none() && !reader.list(&path.join("obs"), 1)?.is_empty() {
            return Err(Error::Unsupported("stream has consumer state"));
        }

        let raw = read_metadata(&mut reader, &path, format::key(name))?;
        if raw.first() != Some(&b'{') {
            return Err(Error::Invalid("expected Go metadata object"));
        }
        let profile: Profile = serde_json::from_slice(&raw)?;
        profile.check(name)?;
        let (state, messages) = read_messages(&mut reader, &path, name, limits)?;
        if profile.max_bytes > 0 && state.live_bytes > profile.max_bytes as u64 {
            return Err(Error::Invalid("stream exceeds configured byte limit"));
        }
        for subject in state.subject_counts.keys() {
            if !matches_subject(&profile.subjects[0], subject) {
                return Err(Error::Invalid("message outside configured subject"));
            }
        }
        let mut consumers = std::collections::BTreeMap::new();
        if let Some((durable, floor)) = expected {
            // Verified messages have strictly increasing positive sequences.
            // Index N-1 can contain N only if the whole prefix is present.
            if floor == 0
                || floor > messages.len() as u64
                || messages[floor as usize - 1].sequence != floor
            {
                return Err(Error::Invalid("incomplete acknowledged prefix"));
            }
            let consumer = acknowledged::read(
                &mut reader,
                &path.join("obs"),
                name,
                state.last_sequence,
                durable,
                floor,
            )?;
            consumers.insert(durable.to_owned(), consumer);
        }
        reader.finish()?;
        Ok(Self {
            stream: ImportedStream {
                format: SNAPSHOT_FORMAT.into(),
                upstream_revision: UPSTREAM_REVISION.into(),
                name: name.into(),
                created: profile.created,
                metadata: serde_json::from_slice(&raw)?,
                state,
                messages,
                consumers,
            },
        })
    }

    /// Consume the validated view without reading any source files again.
    pub fn into_stream(self) -> ImportedStream {
        self.stream
    }

    pub fn name(&self) -> &str {
        &self.stream.name
    }

    pub fn state(&self) -> &StreamState {
        &self.stream.state
    }

    /// Live messages only, in ascending original sequence order.
    pub fn messages(&self) -> &[Message] {
        &self.stream.messages
    }

    /// A deleted or absent sequence never aliases a later retained record.
    pub fn get(&self, sequence: u64) -> Option<&Message> {
        let i = self
            .stream
            .messages
            .binary_search_by_key(&sequence, |m| m.sequence)
            .ok()?;
        self.stream.messages.get(i)
    }
}

fn only_directory(reader: &mut Reader, path: &Path) -> Result<String> {
    let entries = reader.list(path, 2)?;
    match entries.as_slice() {
        [(name, true)] => Ok(name.clone()),
        _ => Err(Error::Unsupported("expected exactly one store directory")),
    }
}

// Parse the original checksummed bytes directly. Going through a generic
// JSON object first would collapse duplicate configuration keys.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    #[serde(rename = "Created")]
    created: String,
    name: String,
    subjects: [String; 1],
    retention: String,
    max_consumers: i64,
    max_msgs: i64,
    max_bytes: i64,
    max_age: i64,
    max_msgs_per_subject: i64,
    max_msg_size: i64,
    discard: String,
    storage: String,
    num_replicas: u64,
    duplicate_window: i64,
    compression: String,
    allow_direct: bool,
    mirror_direct: bool,
    sealed: bool,
    deny_delete: bool,
    deny_purge: bool,
    allow_rollup_hdrs: bool,
    consumer_limits: serde_json::Value,
    allow_msg_ttl: bool,
    metadata: Level,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum Level {
    #[serde(rename = "_nats.req.level")]
    Required(String),
}

impl Profile {
    fn check(&self, name: &str) -> Result<()> {
        if self.name != name {
            return Err(Error::Invalid("stream name differs from directory"));
        }
        if !self.created.ends_with('Z')
            || !matches!(self.created.len(), 20 | 22..=30)
            || OffsetDateTime::parse(&self.created, &Rfc3339).is_err()
        {
            return Err(Error::Invalid("expected Go UTC creation timestamp"));
        }
        if self.storage != "file"
            || self.compression != "none"
            || self.num_replicas != 1
            || self.retention != "limits"
            || self.discard != "old"
            || self.max_age != 0
            || self.max_consumers != -1
            || self.max_msgs != -1
            || self.max_msgs_per_subject != -1
            || self.max_msg_size != -1
            || !matches!(self.max_bytes, -1 | 1..)
            || self.duplicate_window != 120_000_000_000
            || self.allow_direct
            || self.mirror_direct
            || self.sealed
            || self.deny_delete
            || self.deny_purge
            || self.allow_rollup_hdrs
            || self.allow_msg_ttl
            || !self
                .consumer_limits
                .as_object()
                .is_some_and(|m| m.is_empty())
            || !matches!(&self.metadata, Level::Required(s) if s == "0")
        {
            return Err(Error::Unsupported("outside plain single-stream profile"));
        }
        let pattern = &self.subjects[0];
        if pattern.len() > u16::MAX as usize {
            return Err(Error::Limit("stream subject pattern"));
        }
        let mut tokens = pattern.split('.').peekable();
        while let Some(t) = tokens.next() {
            if t == "*" || t == ">" && tokens.peek().is_none() {
                continue;
            }
            if !literal(t) {
                return Err(Error::Unsupported("invalid stream subject pattern"));
            }
        }
        Ok(())
    }
}

fn literal(t: &str) -> bool {
    !t.is_empty()
        && !t
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '*' | '>'))
}

fn matches_subject(pattern: &str, subject: &str) -> bool {
    if !subject.split('.').all(literal) {
        return false;
    }
    let mut actual = subject.split('.');
    for t in pattern.split('.') {
        let Some(part) = actual.next() else {
            return false;
        };
        if t == ">" {
            return true;
        }
        if t != "*" && t != part {
            return false;
        }
    }
    actual.next().is_none()
}
