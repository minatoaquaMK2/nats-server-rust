// SPDX-License-Identifier: Apache-2.0
//! A cut is the exact applied catalog, certified group and fixed membership.
//! The sender's vote, voter id, credentials and uncommitted suffix never travel.
use super::*;
use nats_openraft_apply::{Membership, Meta};
use nats_rust_jetstream::replica::Replica;
use openraft::BasicNode;
use std::collections::BTreeMap;

pub(crate) const MAX_SNAPSHOT: usize = LIMIT;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub(crate) const LOG_TRIGGER: u64 = 128;
pub(super) const BYTE_TRIGGER: usize = 2 * 1024 * 1024;

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selection {
    Build,
    Install,
    Repack,
}
pub(crate) const LOCAL: &str = "full-v1:local-v1:";
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub(crate) const PRIVATE: &str = "full-v1:private-v3:";

/// The older fixed v2 and TCP laboratory profiles retain their original
/// admission and storage formats. A private group names its entire roster.
pub(crate) fn supported(group: &str) -> bool {
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    if let Some(hash) = group.strip_prefix(PRIVATE) {
        return hash.len() == 64
            && hash.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'));
    }
    group.starts_with(LOCAL)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Catalog {
    version: u8,
    group: String,
    meta: Meta,
    state: String,
}

pub(crate) fn membership(nodes: &BTreeMap<u64, BasicNode>) -> io::Result<Membership> {
    if !nodes.keys().copied().eq(1..=3) {
        return Err(bad("expected three pinned members"));
    }
    let config = openraft::alias::MembershipOf::<Kind>::new(
        vec![nodes.keys().copied().collect()],
        nodes.clone(),
    )
    .map_err(io::Error::other)?;
    Ok(Membership::new(Some(Id::new_term_index(0, 0)), config))
}

pub(crate) fn position(meta: &Meta) -> io::Result<Id> {
    let id = meta
        .last_log_id
        .ok_or_else(|| bad("missing snapshot log id"))?;
    if id.index() == 0 || id.index() == u64::MAX || id.committed_leader_id().term == 0 {
        return Err(bad("invalid snapshot log id"));
    }
    Ok(id)
}

pub(crate) fn encode(group: &str, meta: &Meta, replica: &Replica) -> io::Result<Vec<u8>> {
    let catalog = Catalog {
        version: 1,
        group: group.to_owned(),
        meta: meta.clone(),
        state: String::from_utf8(replica.checkpoint()?).map_err(io::Error::other)?,
    };
    let bytes = serde_json::to_vec(&catalog).map_err(io::Error::other)?;
    if bytes.len() > MAX_SNAPSHOT {
        return Err(bad("snapshot capacity exceeded"));
    }
    Ok(bytes)
}

pub(crate) fn decode(group: &str, data: &[u8]) -> io::Result<(Meta, Replica)> {
    if !supported(group) || data.len() > MAX_SNAPSHOT {
        return Err(bad("snapshot outside replicated catalog profile"));
    }
    let image: Catalog = serde_json::from_slice(data).map_err(io::Error::other)?;
    let nodes = image
        .meta
        .last_membership
        .nodes()
        .map(|(&id, node)| (id, node.clone()))
        .collect();
    position(&image.meta)?;
    if image.version != 1
        || image.group != group
        || image.meta.last_membership != membership(&nodes)?
    {
        return Err(bad("invalid snapshot version, roster or membership"));
    }
    let replica = Replica::restore(image.state.as_bytes())?;
    if !replica.is_catalog() || encode(group, &image.meta, &replica)? != data {
        return Err(bad("noncanonical catalog snapshot"));
    }
    Ok((image.meta, replica))
}

// Only the short descriptor is JSON-encoded on every vote, append or commit.
// The immutable canonical snapshot follows the descriptor and suffix, in
// the same checksummed, fsynced, atomically renamed raft.full generation.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Boundary {
    version: u8,
    pub(super) through: Id,
    pub(super) purged: Option<Id>,
    digest: String,
    #[serde(skip)]
    pub(super) bytes: Arc<Vec<u8>>,
}

// A crash can leave both the newly selected snapshot and the old log.
// If the genesis entry is still available, neither copy may contradict it.
fn check_membership(entries: &[Entry], expected: &Membership) -> io::Result<()> {
    if let Some(first) = entries.first().filter(|e| e.log_id.index() == 0) {
        match &first.payload {
            openraft::EntryPayload::Membership(m)
                if first.log_id == Id::new_term_index(0, 0) && expected.membership() == m => {}
            _ => return Err(bad("retained membership disagrees with snapshot")),
        }
    }
    Ok(())
}

impl Boundary {
    pub(super) fn attach(
        &mut self,
        group: &str,
        entries: &[Entry],
        data: Vec<u8>,
    ) -> io::Result<()> {
        if self.version != 2 || format!("{:x}", Sha256::digest(&data)) != self.digest {
            return Err(bad("snapshot checksum or version mismatch"));
        }
        let (meta, _) = decode(group, &data)?;
        if meta.last_log_id != Some(self.through) {
            return Err(bad("snapshot descriptor and applied id disagree"));
        }
        check_membership(entries, &meta.last_membership)?;
        self.bytes = Arc::new(data);
        Ok(())
    }
}

impl Image {
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    pub(crate) fn verify_roster(&self, members: &BTreeMap<u64, BasicNode>) -> io::Result<()> {
        let expected = membership(members)?;
        check_membership(&self.entries, &expected)?;
        if self.entries.iter().any(|e| {
            e.log_id.index() != 0 && matches!(e.payload, openraft::EntryPayload::Membership(_))
        }) {
            return Err(bad("unexpected private membership change"));
        }
        if let Some(cut) = &self.cut {
            let (meta, _) = decode(&self.group, &cut.bytes)?;
            if meta.last_membership != expected {
                return Err(bad("snapshot outside pinned voter set"));
            }
        }
        Ok(())
    }

    pub(super) fn purged(&self) -> Option<Id> {
        self.cut.as_ref().and_then(|c| c.purged)
    }

    pub(super) fn check_cut(&self) -> io::Result<()> {
        let Some(cut) = &self.cut else { return Ok(()) };
        let id = cut.through;
        if !supported(&self.group)
            || !(1..=3).contains(&self.voter)
            || cut.bytes.is_empty()
            || !self.includes(&id)
            || self
                .committed
                .is_none_or(|c| c < id || c.index() < id.index())
            || self.vote.is_none_or(|v| {
                !(1..=3).contains(&v.leader_id.voted_for)
                    || self
                        .committed
                        .is_some_and(|c| v.leader_id.term < c.committed_leader_id().term)
            })
            || cut.purged.is_some_and(|p| {
                p > id
                    || p.index() > id.index()
                    || (p.index() == 0) != (p.committed_leader_id().term == 0)
            })
            || self.entries.iter().any(|e| {
                e.log_id.index() != 0 && matches!(e.payload, openraft::EntryPayload::Membership(_))
            })
        {
            return Err(bad("inconsistent compacted Raft image"));
        }
        Ok(())
    }

    pub(super) fn trim(&mut self, id: Id) -> io::Result<()> {
        let Some(cut) = &self.cut else {
            return Err(bad("no durable snapshot; refusing to purge"));
        };
        if !self.includes(&id) || id > cut.through || id.index() > cut.through.index() {
            return Err(bad("purge outside durable snapshot"));
        }
        self.entries.retain(|e| e.log_id.index() > id.index());
        self.cut.as_mut().unwrap().purged = Some(id);
        Ok(())
    }
}

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
impl Store {
    pub(crate) async fn pressure(&mut self) -> io::Result<Id> {
        self.1.notified().await;
        self.read_committed()
            .await?
            .ok_or_else(|| bad("pressure without commit"))
    }

    // Only before network startup, while the original voter lease is held.
    // A legacy file may have no free slot for even the election's blank log.
    pub(crate) async fn needs_repack(&self) -> io::Result<bool> {
        let guard = self.0.lock().await;
        let image = guard.read()?;
        let Some(id) = image.committed else {
            return Ok(false);
        };
        if id.index() == 0 || image.purged() == Some(id) {
            return Ok(false);
        }
        Ok(image.entries.len() >= LOG_TRIGGER as usize
            || serde_json::to_vec(image).map_err(io::Error::other)?.len() >= BYTE_TRIGGER)
    }

    pub(crate) async fn selected(&self) -> io::Result<Option<Arc<Vec<u8>>>> {
        Ok(self
            .0
            .lock()
            .await
            .read()?
            .cut
            .as_ref()
            .map(|c| c.bytes.clone()))
    }

    // A builder has no authority to advance commit or to remove a log.
    // Only an incoming committed snapshot may bridge a gap. OpenRaft
    // truncates conflicting tails first. Keep any matching later entries.
    pub(crate) async fn select(
        &self,
        group: String,
        meta: Meta,
        data: Vec<u8>,
        selection: Selection,
    ) -> io::Result<()> {
        let id = position(&meta)?;
        self.update(move |image| {
            if image.group != group || !supported(&group) {
                return Err(bad("checkpoint group changed"));
            }
            if selection == Selection::Repack && image.committed != Some(id) {
                return Err(bad("startup snapshot must cover exactly the local commit"));
            }
            check_membership(&image.entries, &meta.last_membership)?;
            if decode(&group, &data)?.0 != meta {
                return Err(bad("snapshot round trip mismatch"));
            }
            if let Some(old) = &image.cut {
                if old.through == id {
                    if *old.bytes != data {
                        return Err(bad("conflicting equal snapshot"));
                    }
                    return if selection == Selection::Repack {
                        image.trim(id)
                    } else {
                        Ok(())
                    };
                }
                if old.through >= id || old.through.index() >= id.index() {
                    return Err(bad("snapshot would regress"));
                }
            }
            if selection == Selection::Install {
                if image
                    .committed
                    .is_some_and(|c| c > id || (c.index() >= id.index() && c != id))
                    || image
                        .entries
                        .last()
                        .is_some_and(|e| e.log_id.index() >= id.index() && !image.includes(&id))
                {
                    return Err(bad("received snapshot conflicts with local log"));
                }
                image.entries.retain(|e| e.log_id.index() > id.index());
                image.committed = Some(id);
            } else if !image.includes(&id)
                || image
                    .committed
                    .is_none_or(|c| c < id || c.index() < id.index())
            {
                return Err(bad("snapshot was not applied from this committed log"));
            }
            image.cut = Some(Boundary {
                version: 2,
                through: id,
                purged: if selection == Selection::Install {
                    Some(id)
                } else {
                    image.purged()
                },
                digest: format!("{:x}", Sha256::digest(&data)),
                bytes: Arc::new(data),
            });
            if selection == Selection::Repack {
                image.trim(id)?;
            }
            Ok(())
        })
        .await
    }
}
#[cfg(test)]
#[path = "checkpoint_tests.rs"]
mod tests;
