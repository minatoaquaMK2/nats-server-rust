// SPDX-License-Identifier: Apache-2.0
//! Bounded transactional storage for this Rust server's local MQTT sessions.
//! It is not a JetStream file format, durable cluster, or unbounded spool.
use crate::auth::Authority;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::{Bytes, BytesMut};
use fs2::FileExt as _;
use nats_rust_transports::mqtt::{self, Publish, QoS};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::Instant;

pub(super) type Key = (String, String);
const MAX_SESSIONS: usize = 1024;
const MAX_FILTERS: usize = 4096;
const MAX_OUTBOX: usize = 4096;
const MAX_STAGE: usize = 4096;
const MAX_STATE_BYTES: usize = 48 << 20;
pub(super) const SEND_BATCH: usize = 32;

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid local MQTT session state",
    )
}

pub(super) fn full() -> io::Error {
    io::Error::other("local MQTT session storage limit exceeded")
}

mod byte64 {
    use super::*;
    pub fn serialize<S: serde::Serializer>(data: &Bytes, to: S) -> Result<S::Ok, S::Error> {
        to.serialize_str(&STANDARD.encode(data))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Bytes, D::Error> {
        STANDARD
            .decode(String::deserialize(d)?)
            .map(Bytes::from)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Message {
    pub topic: String,
    #[serde(with = "byte64")]
    pub payload: Bytes,
    pub qos: u8,
    pub retain: bool,
}

impl Message {
    pub(super) fn from_publish(p: &Publish) -> Self {
        Self {
            topic: p.topic.clone(),
            payload: p.payload.clone(),
            qos: p.qos as u8,
            retain: p.retain,
        }
    }

    pub fn publish(&self, id: u16, dup: bool) -> io::Result<Publish> {
        let qos = match self.qos {
            1 => QoS::AtLeastOnce,
            2 => QoS::ExactlyOnce,
            _ => return Err(invalid()),
        };
        let mut p = Publish::from_bytes(self.topic.clone(), qos, self.payload.clone());
        p.pkid = id;
        p.dup = dup;
        p.retain = self.retain;
        Ok(p)
    }

    fn size(&self) -> usize {
        // Safe upper bound for JSON with escaped UTF-8 strings and base64.
        256 + self.topic.len().saturating_mul(6) + self.payload.len().saturating_mul(2)
    }

    fn wire_size(&self) -> usize {
        self.topic
            .len()
            .saturating_add(self.payload.len())
            .saturating_add(8)
    }

    fn valid(&self) -> bool {
        (1..=2).contains(&self.qos)
            && mqtt::subject(&self.topic, false).is_ok_and(|s| crate::subject::valid(&s, true))
    }
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
enum Stage {
    Queued,
    Publish(u16),
    PubRel(u16),
}

impl Stage {
    fn id(self) -> Option<u16> {
        match self {
            Self::Queued => None,
            Self::Publish(id) | Self::PubRel(id) => Some(id),
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Delivery {
    stage: Stage,
    pub source_filter: Option<String>,
    pub msg: Message,
}

impl Delivery {
    pub fn in_flight(&self) -> bool {
        self.stage.id().is_some()
    }
}

#[derive(Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Saved {
    pub principal: String,
    pub token_protected: bool,
    #[serde(default, skip_serializing_if = "Authority::is_inherited")]
    pub authority: Authority,
    pub filters: BTreeMap<String, u8>,
    pub incoming: BTreeMap<u16, Message>,
    pub outgoing: VecDeque<Delivery>,
    next: u16,
}

impl Saved {
    pub fn queue(&mut self, msg: Message, source_filter: Option<String>) -> io::Result<()> {
        if self.outgoing.len() >= MAX_OUTBOX {
            return Err(full());
        }
        self.outgoing.push_back(Delivery {
            msg,
            source_filter,
            stage: Stage::Queued,
        });
        Ok(())
    }

    pub fn stage(
        &mut self,
        id: u16,
        message: Message,
        inflight: usize,
        bytes: usize,
    ) -> io::Result<()> {
        use mqtt::decision::{inbound_qos2_step, STAGE_AND_REC};
        if inbound_qos2_step(self.incoming.contains_key(&id), false) != STAGE_AND_REC {
            return Ok(());
        }
        if self.incoming.len() >= inflight.min(MAX_STAGE)
            || self
                .incoming
                .values()
                .fold(message.wire_size(), |total, m| {
                    total.saturating_add(m.wire_size())
                })
                > bytes
        {
            return Err(full());
        }
        self.incoming.insert(id, message);
        Ok(())
    }

    pub fn set_filter(&mut self, name: String, qos: u8) -> io::Result<()> {
        if self.filters.len() >= MAX_FILTERS && !self.filters.contains_key(&name) {
            return Err(full());
        }
        self.filters.insert(name, qos);
        Ok(())
    }

    /// Record the first send before returning any wire frames. Queued entries
    /// are never labelled DUP until they have been reserved for a first send.
    /// A disconnect after reservation but before write may conservatively mark
    /// the eventual first successful wire write as a retry.
    pub fn drive(
        &mut self,
        window: usize,
        ready: &BTreeMap<u16, Instant>,
        now: Instant,
    ) -> io::Result<Vec<(u16, Bytes)>> {
        let mut used: BTreeSet<_> = self.outgoing.iter().filter_map(|m| m.stage.id()).collect();
        let mut batch = Vec::new();
        for d in &mut self.outgoing {
            let mut duplicate = true;
            if d.stage == Stage::Queued {
                if used.len() >= window.min(MAX_OUTBOX) {
                    continue;
                }
                loop {
                    self.next = self.next.wrapping_add(1).max(1);
                    if used.insert(self.next) {
                        break;
                    }
                }
                d.stage = Stage::Publish(self.next);
                duplicate = false;
            }
            let id = d.stage.id().ok_or_else(invalid)?;
            if ready.get(&id).is_some_and(|&next| next > now) {
                continue;
            }
            let wire = if matches!(d.stage, Stage::PubRel(_)) {
                mqtt::ack(0x62, id)
            } else {
                let mut bytes = BytesMut::new();
                d.msg
                    .publish(id, duplicate)?
                    .write(&mut bytes)
                    .map_err(|_| invalid())?;
                bytes.freeze()
            };
            batch.push((id, wire));
            if batch.len() >= SEND_BATCH {
                break;
            }
        }
        Ok(batch)
    }

    /// Do not evict a pending delivery for an ACK of another phase. MQTT
    /// requires reissuing PUBREL after duplicate PUBREC for that same ID.
    pub fn acknowledge(&mut self, kind: u8, id: u16) -> io::Result<Reply> {
        let Some(index) = self.outgoing.iter().position(|d| d.stage.id() == Some(id)) else {
            return Ok(Reply::Ignore);
        };
        let d = &mut self.outgoing[index];
        match (kind, d.stage, d.msg.qos) {
            (0x50, Stage::Publish(_) | Stage::PubRel(_), 2) => {
                d.stage = Stage::PubRel(id);
                Ok(Reply::PubRel)
            }
            (0x40, Stage::Publish(_), 1) | (0x70, Stage::PubRel(_), 2) => {
                self.outgoing.remove(index);
                Ok(Reply::Complete)
            }
            _ => Err(invalid()),
        }
    }

    /// Restore a retry window relative to this connection. Instants are never
    /// persisted; fresh queued work can be sent without waiting on the timer.
    pub fn deadlines(&self, wait: Duration) -> BTreeMap<u16, Instant> {
        let deadline = Instant::now() + wait;
        self.outgoing
            .iter()
            .filter_map(|d| d.stage.id().map(|id| (id, deadline)))
            .collect()
    }

    fn budget(&self) -> io::Result<usize> {
        if self.filters.len() > MAX_FILTERS
            || self.incoming.len() > MAX_STAGE
            || self.outgoing.len() > MAX_OUTBOX
            || self.principal.contains('\0')
        {
            return Err(invalid());
        }
        let mut bytes = 512 + self.principal.len().saturating_mul(6);
        let mut ids = BTreeSet::new();
        for (name, qos) in &self.filters {
            if *qos > 2
                || !mqtt::patterns(name)
                    .is_ok_and(|patterns| patterns.iter().all(|p| crate::subject::valid(p, false)))
            {
                return Err(invalid());
            }
            bytes = bytes.saturating_add(32 + name.len().saturating_mul(6));
        }
        for (id, m) in &self.incoming {
            if *id == 0 || m.qos != 2 || !m.valid() {
                return Err(invalid());
            }
            bytes = bytes.saturating_add(m.size());
        }
        for d in &self.outgoing {
            if !d.msg.valid()
                || d.stage.id().is_some_and(|id| id == 0 || !ids.insert(id))
                || matches!(d.stage, Stage::PubRel(_)) && d.msg.qos != 2
                || d.source_filter
                    .as_ref()
                    .is_some_and(|f| !d.in_flight() && !self.filters.contains_key(f))
            {
                return Err(invalid());
            }
            bytes = bytes.saturating_add(d.msg.size());
            if let Some(f) = &d.source_filter {
                bytes = bytes.saturating_add(32 + f.len().saturating_mul(6));
            }
        }
        Ok(bytes)
    }
}

pub(super) enum Reply {
    PubRel,
    Complete,
    Ignore,
}

#[derive(Clone, Deserialize, Eq, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Records {
    version: u8,
    pub accounts: BTreeMap<String, BTreeMap<String, Saved>>,
}

impl Default for Records {
    fn default() -> Self {
        Self {
            version: 1,
            accounts: BTreeMap::new(),
        }
    }
}

impl Records {
    pub fn get(&self, key: &Key) -> Option<&Saved> {
        self.accounts.get(&key.0)?.get(&key.1)
    }

    pub fn get_mut(&mut self, key: &Key) -> io::Result<&mut Saved> {
        self.accounts
            .get_mut(&key.0)
            .and_then(|s| s.get_mut(&key.1))
            .ok_or_else(invalid)
    }

    pub fn add(
        &mut self,
        key: &Key,
        principal: String,
        token_protected: bool,
        authority: Authority,
    ) -> io::Result<()> {
        if self.accounts.values().map(|s| s.len()).sum::<usize>() >= MAX_SESSIONS {
            return Err(full());
        }
        self.accounts.entry(key.0.to_owned()).or_default().insert(
            key.1.to_owned(),
            Saved {
                principal,
                token_protected,
                authority,
                ..Saved::default()
            },
        );
        Ok(())
    }

    pub fn remove(&mut self, key: &Key) {
        if let Some(s) = self.accounts.get_mut(&key.0) {
            s.remove(&key.1);
            if s.is_empty() {
                self.accounts.remove(&key.0);
            }
        }
    }

    fn check(&self) -> io::Result<()> {
        if self.version != 1
            || self.accounts.len() > MAX_SESSIONS
            || self.accounts.values().map(|s| s.len()).sum::<usize>() > MAX_SESSIONS
        {
            return Err(invalid());
        }
        let mut bytes = 512usize;
        for (a, sessions) in &self.accounts {
            if a.is_empty() || a.contains('\0') {
                return Err(invalid());
            }
            bytes = bytes.saturating_add(32 + a.len().saturating_mul(6));
            for (cid, s) in sessions {
                if cid.is_empty() || cid.len() > u16::MAX as usize || cid.contains('\0') {
                    return Err(invalid());
                }
                bytes = bytes.saturating_add(32 + cid.len().saturating_mul(6) + s.budget()?);
                if bytes > MAX_STATE_BYTES {
                    return Err(full());
                }
            }
        }
        Ok(())
    }
}

pub(super) struct Store {
    dir: PathBuf,
    _lock: File,
    data: Records,
    poisoned: bool,
}

impl Store {
    pub fn open(root: &Path) -> io::Result<Self> {
        let dir = root.join("mqtt-rust-sessions-v1");
        let mut create = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            create.mode(0o700);
        }
        match create.create(&dir) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
            result => result?,
        }
        if !fs::symlink_metadata(&dir)?.is_dir() {
            return Err(invalid());
        }

        let lock = dir.join("lock");
        let state = dir.join("state.json");
        // The directory is local trusted server storage; refuse accidentally
        // redirected entries and hold a platform advisory lock for its lifetime.
        for p in [&lock, &state] {
            match fs::symlink_metadata(p) {
                Ok(m) if m.is_file() => (),
                Ok(_) => return Err(invalid()),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
        }
        let mut lock_options = OpenOptions::new();
        lock_options
            .create(true)
            .truncate(false)
            .read(true)
            .write(true);
        let lock = lock_options.open(lock)?;
        lock.try_lock_exclusive()?;
        let data: Records = match File::open(&state) {
            Ok(file) => {
                if file.metadata()?.len() > MAX_STATE_BYTES as u64 {
                    return Err(full());
                }
                serde_json::from_reader(file).map_err(|_| invalid())?
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Records::default(),
            Err(e) => return Err(e),
        };
        data.check()?;
        #[cfg(unix)]
        File::open(root)?.sync_all()?;
        Ok(Self {
            dir,
            _lock: lock,
            data,
            poisoned: false,
        })
    }

    pub fn view(&self) -> io::Result<&Records> {
        if self.poisoned {
            return Err(invalid());
        }
        Ok(&self.data)
    }

    pub fn edit<T>(&mut self, mutate: impl FnOnce(&mut Records) -> io::Result<T>) -> io::Result<T> {
        let mut draft = self.view()?.clone();
        let answer = mutate(&mut draft)?;
        if draft != self.data {
            draft.check()?;
            if let Err(err) = save(&self.dir, &draft) {
                // A completed rename followed by failure syncing the directory
                // has an uncertain durable result. Do not accept more work
                // from a potentially stale in-memory snapshot.
                self.poisoned = true;
                return Err(err);
            }
            self.data = draft;
        }
        Ok(answer)
    }
}

fn save(dir: &Path, data: &Records) -> io::Result<()> {
    let temp = dir.join(format!("{:032x}.tmp", rand::random::<u128>()));
    let result = (|| {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        {
            let mut buf = io::BufWriter::new(&mut file);
            serde_json::to_writer(&mut buf, data)?;
            buf.flush()?;
        }
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, dir.join("state.json"))?;
        #[cfg(unix)]
        File::open(dir)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(qos: u8) -> Message {
        Message {
            qos,
            topic: "office/test".into(),
            payload: Bytes::from_static(b"two\0fields\xff"),
            retain: false,
        }
    }

    fn key() -> Key {
        ("$G".into(), "office-client".into())
    }

    #[test]
    fn disk_lock_and_failed_transaction_do_not_replace_state() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut db = Store::open(root).unwrap();
        db.edit(|r| r.add(&key(), "user".to_owned(), true, Authority::Inherited))
            .unwrap();
        assert!(Store::open(root).is_err());
        let err = db.edit(|r| {
            r.get_mut(&key())?.set_filter("office/#".into(), 2)?;
            Err::<(), _>(full())
        });
        assert!(err.is_err());
        assert!(db.view().unwrap().get(&key()).unwrap().filters.is_empty());
        drop(db);
        let db = Store::open(root).unwrap();
        let view = db.view().unwrap().get(&key()).unwrap();
        assert!(view.filters.is_empty() && view.token_protected);
        assert_eq!(view.principal, "user");
    }

    #[test]
    fn same_packet_id_and_stage_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let now = Instant::now();
        let mut db = Store::open(root).unwrap();
        let first = db
            .edit(|r| {
                r.add(&key(), String::new(), false, Authority::Inherited)?;
                let s = r.get_mut(&key())?;
                s.set_filter("office/#".into(), 2)?;
                s.queue(sample(2), Some("office/#".into()))?;
                s.stage(1, sample(2), 1, 1024)?;
                s.drive(1, &BTreeMap::new(), now)
            })
            .unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].1[0], 0x34);
        let id = first[0].0;
        drop(db);
        let mut db = Store::open(root).unwrap();
        let next = db
            .edit(|r| r.get_mut(&key())?.drive(1, &BTreeMap::new(), now))
            .unwrap();
        assert_eq!(next[0].0, id);
        assert_eq!(next[0].1[0], 0x3c);
        assert!(matches!(
            db.edit(|r| r.get_mut(&key())?.acknowledge(0x50, id))
                .unwrap(),
            Reply::PubRel
        ));
        drop(db);
        let mut db = Store::open(root).unwrap();
        let rel = db
            .edit(|r| r.get_mut(&key())?.drive(1, &BTreeMap::new(), now))
            .unwrap();
        assert_eq!(rel, vec![(id, mqtt::ack(0x62, id))]);
        assert!(db
            .edit(|r| r.get_mut(&key())?.acknowledge(0x40, id))
            .is_err());
        assert!(matches!(
            db.edit(|r| r.get_mut(&key())?.acknowledge(0x70, id))
                .unwrap(),
            Reply::Complete
        ));
        let s = db.view().unwrap().get(&key()).unwrap();
        assert!(s.outgoing.is_empty());
        assert_eq!(s.incoming[&1].payload, sample(2).payload);
    }

    #[test]
    fn window_does_not_lose_queued_or_duplicate_staging() {
        let now = Instant::now();
        let mut saved = Saved::default();
        saved.queue(sample(1), None).unwrap();
        saved.queue(sample(2), None).unwrap();
        let mut changed = sample(2);
        changed.payload = Bytes::from_static(b"changed");
        saved.stage(1, sample(2), 1, 1024).unwrap();
        saved.stage(1, changed.clone(), 1, 1024).unwrap();
        assert!(saved.stage(2, changed, 1, 1024).is_err());
        assert_eq!(saved.incoming[&1].payload, sample(2).payload);
        let first = saved.drive(1, &BTreeMap::new(), now).unwrap();
        assert_eq!(first.len(), 1);
        let id = first[0].0;
        let deadlines = BTreeMap::from([(id, now + Duration::from_millis(10))]);
        assert!(saved.drive(1, &deadlines, now).unwrap().is_empty());
        assert!(matches!(
            saved.acknowledge(0x40, id).unwrap(),
            Reply::Complete
        ));
        let second = saved.drive(1, &deadlines, now).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].1[0], 0x34);
        assert_ne!(second[0].0, id);
    }

    #[test]
    fn corrupt_document_is_not_a_fresh_session() {
        let dir = tempfile::tempdir().unwrap();
        drop(Store::open(dir.path()).unwrap());
        fs::write(
            dir.path().join("mqtt-rust-sessions-v1").join("state.json"),
            br#"{"version":2,"accounts":{}}"#,
        )
        .unwrap();
        assert!(Store::open(dir.path()).is_err());
    }
}
