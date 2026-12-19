// SPDX-License-Identifier: Apache-2.0
//! Bounded atomic images. The ordinary local catalog can checkpoint its prefix.
#[path = "checkpoint.rs"]
pub(super) mod checkpoint;
use nats_openraft_apply::{Id, Kind};
use openraft::{alias::{EntryOf, VoteOf}, storage::{IOFlushed, RaftLogStorage}, LogState, RaftLogReader};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{fmt::Debug, fs::{self, File}, io::{self, Read, Write}, ops::RangeBounds, path::{Path, PathBuf}, sync::Arc};
use tokio::sync::Mutex;
type Entry = EntryOf<Kind>;
type Vote = VoteOf<Kind>;
const MAGIC: &[u8;8] = b"NR3FULL1";
const COMPACT: &[u8; 8] = b"NR3SNAP2";
const NAME: &str = "raft.full";
const LIMIT: usize = 16 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;
fn bad(s: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, s) }
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Image {
    voter: u64,
    group: String,
    vote: Option<Vote>,
    committed: Option<Id>,
    entries: Vec<Entry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cut: Option<checkpoint::Boundary>,
}
impl Image {
    fn includes(&self, id: &Id) -> bool {
        if self.purged().as_ref() == Some(id) { return true; }
        let first = self.purged().map_or(0, |p| p.index().saturating_add(1));
        id.index().checked_sub(first).and_then(|n| usize::try_from(n).ok())
            .and_then(|i| self.entries.get(i)).is_some_and(|e| &e.log_id == id)
    }
    fn check(&self) -> io::Result<()> {
        let first = self.purged().map_or(0, |p| p.index().saturating_add(1));
        if self.entries.len() > MAX_ENTRIES
            || self.purged().zip(self.entries.first()).is_some_and(|(p,e)| p >= e.log_id)
            || self.entries.iter().enumerate().any(|(i,e)| {
                e.log_id.index() == u64::MAX || Some(e.log_id.index()) != first.checked_add(i as u64)
            })
            || self.entries.windows(2).any(|e| e[0].log_id >= e[1].log_id)
            || self.committed.as_ref().is_some_and(|id| !self.includes(id)) {
            return Err(bad("invalid or oversized contiguous Raft image"));
        }
        self.check_cut()
    }
    fn load(path: &Path) -> io::Result<Self> {
        if !fs::symlink_metadata(path)?.is_file() { return Err(bad("expected regular image")); }
        let mut f = File::open(path)?;
        let mut header = [0_u8;40];
        f.read_exact(&mut header)?;
        let mut body = Vec::new();
        f.take((LIMIT+1) as u64).read_to_end(&mut body)?;
        if body.len() > LIMIT || header[8..] != Sha256::digest(&body)[..] {
            return Err(bad("damaged or unsupported full image"));
        }
        let payload = if &header[..8] == COMPACT {
            let split = body.iter().position(|&c| c == b'\n').ok_or_else(|| bad("missing snapshot payload"))?;
            let data = body.split_off(split + 1);
            body.truncate(split);
            Some(data)
        } else if &header[..8] == MAGIC { None } else { return Err(bad("unsupported Raft image version")); };
        let mut image: Self = serde_json::from_slice(&body).map_err(io::Error::other)?;
        match (&mut image.cut, payload) {
            (Some(cut), Some(bytes)) => cut.attach(&image.group, &image.entries, bytes)?,
            (None, None) => {},
            _ => return Err(bad("mismatched Raft image version")),
        }
        image.check()?;
        if serde_json::to_vec(&image).map_err(io::Error::other)? != body { return Err(bad("noncanonical full image")); }
        Ok(image)
    }
    pub(super) fn initialized(folder: &Path, voter: u64, group: &str) -> io::Result<Self> {
        let image = Self::load(&folder.join(NAME))?;
        if image.voter != voter || image.group != group || image.vote.is_none() || image.committed.is_none() {
            return Err(bad("not an initialized matching voter"));
        }
        Ok(image)
    }
    fn persist(&self, owner: &dyn Directory, fresh: bool) -> io::Result<usize> {
        let folder = owner.path()?;
        self.check()?;
        let mut body = serde_json::to_vec(self).map_err(io::Error::other)?;
        let (magic, payload) = match &self.cut {
            Some(cut) => {
                body.push(b'\n');
                (COMPACT, cut.bytes.as_slice())
            }
            None => (MAGIC, &[][..]),
        };
        if body.len() + payload.len() > LIMIT { return Err(bad("full image capacity exceeded")); }
        let digest = Sha256::new().chain_update(&body).chain_update(payload).finalize();
        if !fresh && owner.replace([magic, &digest, &body, payload])? {
            return Ok(body.len());
        }
        let mut out = tempfile::NamedTempFile::new_in(folder)?;
        out.write_all(magic)?;
        out.write_all(&digest)?;
        out.write_all(&body)?;
        out.write_all(payload)?;
        out.as_file().sync_all()?;
        let path = folder.join(NAME);
        if fresh { out.persist_noclobber(path) } else { out.persist(path) }.map_err(|e|e.error)?;
        owner.file().sync_all()?;
        Ok(body.len())
    }
}
// Either a fixed deployment's exclusive flock or a continuously held
// owner-local lease. The guard survives cancellation of a pending fsync.
pub(super) trait Directory: Send + Sync {
    fn path(&self) -> io::Result<&Path>;
    fn file(&self) -> &File;
    // Catalog leases can authenticate a prepared update across SIGKILL.
    // Fixed v2, laboratory stores and unsupported filesystems use the
    // original atomic writer. I/O errors never select a fallback.
    fn replace(&self, _parts: [&[u8]; 4]) -> io::Result<bool> { Ok(false) }
    fn check_fresh(&self) -> io::Result<()> {
        if fs::read_dir(self.path()?)?.next().transpose()?.is_some() {
            return Err(bad("fresh directory must be empty"));
        }
        Ok(())
    }
}
impl Directory for (PathBuf, File) {
    fn path(&self) -> io::Result<&Path> { Ok(&self.0) }
    fn file(&self) -> &File { &self.1 }
}
struct Inner { owner: Box<dyn Directory>, image: Image, failed: bool }
impl Inner {
    fn read(&self) -> io::Result<&Image> {
        if self.failed { Err(io::Error::other("storage failure, reopen required")) } else { Ok(&self.image) }
    }
}
#[derive(Clone)]
pub struct Store(Arc<Mutex<Inner>>, Arc<tokio::sync::Notify>);
impl Store {
    /// Call at startup before accepting network traffic. New identities must
    /// be provisioned separately: this module cannot prevent copied keys.
    pub fn open(dir: &Path, voter: u64, group: &str, fresh: bool) -> io::Result<Self> {
        Self::open_claiming(dir, voter, group, fresh, || Ok(()))
    }
    /// The claim must not be attempted before the store has been validated
    /// and locked. Once it is written, never roll it back on I/O failure.
    pub fn open_claiming(dir: &Path, voter: u64, group: &str, fresh: bool,
                         claim: impl FnOnce() -> io::Result<()>) -> io::Result<Self> {
        if voter == 0 || group.is_empty() || !fs::symlink_metadata(dir)?.is_dir() { return Err(bad("invalid voter or directory")); }
        let folder = dir.canonicalize()?;
        let owner = File::open(&folder)?;
        fs2::FileExt::try_lock_exclusive(&owner)?;
        Self::open_locked((folder, owner), voter, group, fresh, claim)
    }
    pub(super) fn open_locked(owner: impl Directory + 'static, voter: u64, group: &str, fresh: bool,
                              claim: impl FnOnce() -> io::Result<()>) -> io::Result<Self> {
        let image = if fresh {
            owner.check_fresh()?;
            claim()?;
            let image = Image { voter, group: group.to_owned(), vote: None, committed: None, entries: Vec::new(), cut: None };
            image.persist(&owner, true)?;
            image
        } else {
            Image::initialized(owner.path()?, voter, group)?
        };
        Ok(Self(Arc::new(Mutex::new(Inner { owner: Box::new(owner), image, failed: false })), Arc::default()))
    }
    async fn update(&self, change: impl FnOnce(&mut Image) -> io::Result<()> + Send + 'static) -> io::Result<()> {
        // The task, not its awaiting caller, retains the lock through fsync,
        // rename and publishing the new state even if the caller is cancelled.
        let mut guard = self.0.clone().lock_owned().await;
        let pressure = self.1.clone();
        tokio::task::spawn_blocking(move || {
            let mut next = guard.read()?.clone();
            change(&mut next)?;
            next.check()?;
            guard.failed = true;
            let trailing = next.persist(guard.owner.as_ref(), false)?;
            let ready = trailing >= checkpoint::BYTE_TRIGGER
                && checkpoint::supported(&next.group)
                && next.committed != guard.image.committed;
            guard.image = next;
            guard.failed = false;
            if ready { pressure.notify_one(); }
            Ok(())
        }).await.map_err(io::Error::other)?
    }
}
impl RaftLogReader<Kind> for Store {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + openraft::OptionalSend>(&mut self, range: R) -> io::Result<Vec<Entry>> {
        let lock = self.0.lock().await;
        Ok(lock.read()?.entries.iter().filter(|e| range.contains(&e.log_id.index())).cloned().collect())
    }
    async fn read_vote(&mut self) -> io::Result<Option<Vote>> { Ok(self.0.lock().await.read()?.vote) }
}
impl RaftLogStorage<Kind> for Store {
    type LogReader = Self;
    async fn get_log_reader(&mut self) -> Self { self.clone() }
    async fn get_log_state(&mut self) -> io::Result<LogState<Kind>> {
        let lock = self.0.lock().await;
        let image = lock.read()?;
        let purged = image.purged();
        Ok(LogState { last_purged_log_id: purged, last_log_id: image.entries.last().map(|e| e.log_id).or(purged) })
    }
    async fn save_vote(&mut self, vote: &Vote) -> io::Result<()> {
        let next = *vote;
        self.update(move |s| {
            if s.vote.is_some_and(|old| !matches!(next.partial_cmp(&old), Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal))) {
                return Err(bad("vote regression or incomparable vote"));
            }
            s.vote = Some(next);
            Ok(())
        }).await
    }
    async fn read_committed(&mut self) -> io::Result<Option<Id>> { Ok(self.0.lock().await.read()?.committed) }
    async fn save_committed(&mut self, next: Option<Id>) -> io::Result<()> {
        self.update(move |s| {
            if next < s.committed || next.is_some_and(|id| !s.includes(&id)) { return Err(bad("invalid commit watermark")); }
            s.committed = next;
            Ok(())
        }).await
    }
    async fn append<I>(&mut self, entries: I, cb: IOFlushed<Kind>) -> io::Result<()>
    where I: IntoIterator<Item=Entry> + openraft::OptionalSend, I::IntoIter: openraft::OptionalSend {
        let incoming: Vec<_> = entries.into_iter().take(MAX_ENTRIES+1).collect();
        let result = self.update(move |s| {
            if s.entries.len() + incoming.len() > MAX_ENTRIES { return Err(bad("full log capacity exceeded")); }
            s.entries.extend(incoming);
            Ok(())
        }).await;
        cb.io_completed(result.as_ref().map(|_| ()).map_err(|e| io::Error::new(e.kind(), e.to_string())));
        result
    }
    async fn truncate_after(&mut self, keep: Option<Id>) -> io::Result<()> {
        self.update(move |s| {
            if keep < s.committed || keep.is_some_and(|id| !s.includes(&id)) { return Err(bad("invalid truncation boundary")); }
            s.entries.retain(|e| keep.is_some_and(|id| e.log_id.index() <= id.index()));
            Ok(())
        }).await
    }
    async fn purge(&mut self, id: Id) -> io::Result<()> {
        self.update(move |s| s.trim(id)).await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use nats_openraft_apply::{Machine, Request};
    use nats_rust_jetstream::replica::{Command, Replica};
    use openraft::{alias::MembershipOf, entry::RaftEntry, storage::RaftStateMachine, type_config::TypeConfigExt, RaftSnapshotBuilder, StorageHelper};
    use serde_json::json;
    fn id(i: u64) -> Id { Id::new_term_index(u64::from(i != 0), i) }
    fn first() -> Entry {
        let m = MembershipOf::<Kind>::new_with_defaults(vec![[1_u64,2,3].into_iter().collect()], [1,2,3]);
        Entry::new_membership(id(0), m)
    }
    fn publish(n: u8) -> Command {
        Command::Publish { subject: "events.data".into(), headers: format!("NATS/1.0\r\nNats-Msg-Id: sample-{n}\r\n\r\n").into_bytes(), payload: vec![n,255] }
    }
    fn app(i: u64, operation: Command) -> Entry { Entry::new_normal(id(i), Request { proposed_ns: 10*i, operation }) }
    #[tokio::test]
    async fn cold_replay_only_committed_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let open = |fresh| Store::open(dir.path(), 1, "test", fresh);
        assert!(open(false).is_err());
        let mut store = open(true).unwrap();
        let vote = Vote::new_committed(1,1);
        store.save_vote(&vote).await.unwrap();
        let create = Command::Create { name: "R".into(), config: json!({"name":"R","storage":"file","subjects":["events.*"],"num_replicas":3}) };
        let (tx, rx) = Kind::oneshot();
        store.append([first(), app(1,create), app(2,publish(0)), app(3,publish(1))], IOFlushed::signal(tx)).await.unwrap();
        rx.await.unwrap().unwrap();
        assert_eq!(Image::load(&dir.path().join(NAME)).unwrap().entries.len(), 4);
        store.save_committed(Some(id(2))).await.unwrap();
        assert!(open(false).is_err());
        drop(store);
        assert!(open(true).is_err());
        assert!(Store::open(dir.path(), 2, "test", false).is_err());
        assert!(Store::open(dir.path(), 1, "other", false).is_err());
        let mut recovered = open(false).unwrap();
        assert_eq!(recovered.read_vote().await.unwrap(), Some(vote));
        assert_eq!(recovered.read_committed().await.unwrap(), Some(id(2)));
        assert_eq!(recovered.get_log_state().await.unwrap().last_log_id, Some(id(3)));
        let mut machine = Machine::default();
        StorageHelper::<Kind,_,_>::new(&mut recovered, &mut machine).with_id(1).get_initial_state().await.unwrap();
        let (pos, members) = machine.applied_state().await.unwrap();
        assert_eq!(pos, Some(id(2)));
        assert_eq!(members.voter_ids().collect::<Vec<_>>(), vec![1,2,3]);
        assert!(machine.get_current_snapshot().await.unwrap().is_none());
        let snap = machine.get_snapshot_builder().await.build_snapshot().await.unwrap();
        #[derive(Deserialize)] struct Inspection { state: Vec<u8> }
        let data: Inspection = serde_json::from_slice(&snap.snapshot).unwrap();
        let mut app = Replica::restore(&data.state).unwrap();
        let get = |sequence| Command::Get { name: "R".into(), sequence };
        assert_eq!(app.apply(40,&get(1)).unwrap()["message"]["data"], "AP8=");
        assert!(app.apply(40,&get(2)).is_err());
        let receipt = app.apply(40,&publish(0)).unwrap();
        assert_eq!(receipt["seq"],1);
        assert_eq!(receipt["duplicate"],true);
        assert_eq!(app.apply(50,&publish(1)).unwrap()["seq"],2);
    }
    #[tokio::test]
    async fn reject_holes_invalid_watermarks_and_committed_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = Store::open(dir.path(),1,"test",true).unwrap();
        s.save_vote(&Vote::new_committed(1,1)).await.unwrap();
        assert!(s.save_vote(&Vote::new(0,1)).await.is_err());
        let (tx,rx) = Kind::oneshot();
        assert!(s.append([Entry::new_blank(id(1))],IOFlushed::signal(tx)).await.is_err());
        assert!(rx.await.unwrap().is_err());
        s.append([first(),Entry::new_blank(id(1)),Entry::new_blank(id(2))],IOFlushed::noop()).await.unwrap();
        s.save_committed(Some(id(1))).await.unwrap();
        assert!(s.save_committed(Some(id(0))).await.is_err());
        assert!(s.save_committed(Some(id(3))).await.is_err());
        assert!(s.save_committed(Some(Id::new_term_index(9,1))).await.is_err());
        assert!(s.truncate_after(None).await.is_err());
        assert!(s.truncate_after(Some(Id::new_term_index(9,1))).await.is_err());
        assert!(s.purge(id(0)).await.is_err());
        s.truncate_after(Some(id(1))).await.unwrap();
        drop(s);
        let mut s = Store::open(dir.path(),1,"test",false).unwrap();
        assert_eq!(s.try_get_log_entries(0..=3).await.unwrap().len(),2);
        assert_eq!(s.read_committed().await.unwrap(),Some(id(1)));
    }
    #[tokio::test]
    async fn never_resume_empty_or_partial_images() {
        let dir = tempfile::tempdir().unwrap();
        let open = |fresh| Store::open(dir.path(),1,"test",fresh);
        let mut s = open(true).unwrap();
        s.save_vote(&Vote::new(1,1)).await.unwrap();
        drop(s);
        assert!(open(false).is_err());
        let mut f = File::options().write(true).open(dir.path().join(NAME)).unwrap();
        f.write_all(b"INCOMPAT").unwrap();
        f.sync_all().unwrap();
        assert!(open(false).is_err());
    }
}
