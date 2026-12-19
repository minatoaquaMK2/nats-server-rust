// Copyright The NATS Authors
// SPDX-License-Identifier: Apache-2.0
// Modified: bounded native FileStore codec for v2.15.4. See NOTICE.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
mod export;
mod format;
#[cfg(target_os = "linux")]
pub use export::{
    export_go_stream, export_snapshot_file, write_go_checkpoint, MAX_BYTES as CHECKPOINT_BYTES,
    MAX_ITEMS as CHECKPOINT_ITEMS,
};
mod import;
mod io;
mod readonly;
pub use readonly::ReadOnlyFileStore;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

pub use import::{import_stream, import_stream_with_limits, Limits};

pub const UPSTREAM_REVISION: &str = "0045630c9d65e23d6173642b071d4c5d78d0de87";
pub const SNAPSHOT_FORMAT: &str = "nats-go-filestore-reader-v1";

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Metadata(serde_json::Error),
    Invalid(&'static str),
    Unsupported(&'static str),
    Limit(&'static str),
}
type Result<T> = std::result::Result<T, Error>;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "store I/O: {e}"),
            Self::Metadata(e) => write!(f, "invalid metadata JSON: {e}"),
            Self::Invalid(e) => write!(f, "invalid store: {e}"),
            Self::Unsupported(e) => write!(f, "unsupported store format: {e}"),
            Self::Limit(e) => write!(f, "store exceeds import limit: {e}"),
        }
    }
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Metadata(e)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImportedStream {
    pub format: String,
    pub upstream_revision: String,
    pub name: String,
    pub created: String,
    /// Parsed Go file metadata; includes configuration not interpreted by this crate.
    pub metadata: serde_json::Value,
    pub state: StreamState,
    pub messages: Vec<Message>,
    pub consumers: BTreeMap<String, Consumer>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamState {
    pub first_sequence: u64,
    /// Last assigned sequence even when the last message was deleted.
    pub last_sequence: u64,
    /// None denotes the zero time in Go StreamState.
    pub first_timestamp_nanoseconds: Option<i64>,
    pub last_timestamp_nanoseconds: Option<i64>,
    pub live_bytes: u64,
    pub subject_counts: BTreeMap<String, u64>,
    /// Inclusive missing-sequence ranges within `[first_sequence, last_sequence]`.
    /// Does not claim to reconstruct removed history before first_sequence.
    pub deleted_ranges: Vec<SequenceRange>,
    /// Number of verified physical records marked tombstone, not deleted count.
    pub physical_tombstones: usize,
    pub physical_erased_records: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SequenceRange {
    pub first: u64,
    pub last: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub sequence: u64,
    pub timestamp_nanoseconds: i64,
    pub subject: String,
    /// Exactly the stored bytes, before protocol re-serialization.
    pub headers: Vec<u8>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SequencePair {
    pub consumer: u64,
    pub stream: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub consumer_sequence: u64,
    /// Go consumer stores downsample to seconds; recovered ns has second precision.
    pub timestamp_nanoseconds: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Consumer {
    pub created: String,
    pub metadata: serde_json::Value,
    pub delivered: SequencePair,
    pub ack_floor: SequencePair,
    pub pending: BTreeMap<u64, Pending>,
    pub redelivered: BTreeMap<u64, u64>,
}
