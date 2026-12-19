// SPDX-License-Identifier: Apache-2.0
//! Stop-and-wait snapshot transfer on the existing signed, point-to-point
//! control route. Partial replies acknowledge offsets only. Only OpenRaft
//! may return the final SnapshotResponse.
use super::super::durable::checkpoint::{self, MAX_SNAPSHOT};
use super::*;
use nats_rust_routes::ControlPeer;
use sha2::{Digest, Sha256};
use std::time::Instant as Clock;

// Serde JSON encodes one byte in at most four bytes including its comma.
// Leave ample room below the existing 3 MiB control frame ceiling.
const BLOCK: usize = 256 * 1024;
const LIFETIME: Duration = Duration::from_secs(10);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    vote: Vote,
    meta: Meta,
    total: usize,
    sha256: [u8; 32],
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Piece {
    header: Header,
    offset: usize,
    bytes: Vec<u8>,
}

impl Piece {
    pub(super) fn owned_by(&self, source: u64) -> bool {
        self.header.vote.is_committed() && self.header.vote.leader_id.voted_for == source
    }
}

#[derive(Serialize, Deserialize)]
enum Progress {
    Next(usize),
    Installed(SnapshotResponse<Kind>),
}

pub(super) async fn send(
    map: &PeerMap,
    target: u64,
    vote: Vote,
    snap: Snapshot,
    ttl: Duration,
) -> Result<SnapshotResponse<Kind>, StreamingError<Kind>> {
    let transfer = async {
        let bus = map
            .routed
            .as_ref()
            .ok_or_else(|| err("snapshot requires a route"))?;
        let key = map
            .trusted
            .get(&target)
            .ok_or_else(|| err("unregistered voter"))?
            .public_key();
        let total = snap.snapshot.len();
        if total == 0
            || total > MAX_SNAPSHOT
            || vote.leader_id.voted_for != map.local
            || !vote.is_committed()
        {
            return Err(err("invalid outgoing snapshot"));
        }
        let header = Header {
            vote,
            meta: snap.meta,
            total,
            sha256: Sha256::digest(&snap.snapshot).into(),
        };
        for (i, bytes) in snap.snapshot.chunks(BLOCK).enumerate() {
            let offset = i * BLOCK;
            let part = Piece {
                header: header.clone(),
                offset,
                bytes: bytes.to_vec(),
            };
            let end = offset + bytes.len();
            match bus
                .call(&key, Request::SnapshotPart(Box::new(part)))
                .await?
            {
                Progress::Next(next) if next == end && next < total => {}
                Progress::Installed(response) if end == total => return Ok(response),
                _ => return Err(err("invalid snapshot transfer response")),
            }
        }
        Err(err("missing final snapshot response"))
    };
    timeout(ttl.min(LIFETIME), transfer)
        .await
        .map_err(err)
        .and_then(|r| r)
        .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e)))
}

struct Partial<P> {
    peer: P,
    header: Header,
    started: Clock,
    bytes: Vec<u8>,
}

pub(super) struct Incoming<P = ControlPeer>(BTreeMap<u64, Partial<P>>);

impl<P> Default for Incoming<P> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<P: Eq> Incoming<P> {
    fn push(
        &mut self,
        source: u64,
        peer: P,
        part: Piece,
        now: Clock,
    ) -> io::Result<Option<Vec<u8>>> {
        self.0
            .retain(|_, old| now.saturating_duration_since(old.started) < LIFETIME);
        // Only two peers of this fixed roster can hold buffers, one each.
        let mut prior = self.0.remove(&source);
        let total = part.header.total;
        if !part.owned_by(source)
            || !(1..=3).contains(&source)
            || !(1..=MAX_SNAPSHOT).contains(&total)
            || part.offset >= total
            || part.bytes.len() != (total - part.offset).min(BLOCK)
        {
            return Err(err("invalid snapshot segment"));
        }
        if part.offset == 0 {
            if self.0.len() >= 2 {
                return Err(err("snapshot receivers busy"));
            }
            prior = Some(Partial {
                peer,
                header: part.header.clone(),
                started: now,
                bytes: Vec::new(),
            });
        } else if prior.as_ref().is_none_or(|p| p.peer != peer) {
            return Err(err("snapshot route changed"));
        }
        let mut data = prior.ok_or_else(|| err("missing first snapshot segment"))?;
        if data.header != part.header || data.bytes.len() != part.offset {
            return Err(err("snapshot range or descriptor changed"));
        }
        data.bytes.extend_from_slice(&part.bytes);
        if data.bytes.len() < total {
            self.0.insert(source, data);
            return Ok(None);
        }
        if data.header.sha256 != <[u8; 32]>::from(Sha256::digest(&data.bytes)) {
            return Err(err("snapshot transfer checksum mismatch"));
        }
        Ok(Some(data.bytes))
    }
}

// OpenRaft can acknowledge an already committed prefix without calling
// install_snapshot. Check known log identities first, including the gap
// between a durable commit and the subsequent application callback.
fn compatible(id: Id, committed: Option<Id>, covered: Option<Id>) -> bool {
    let Some(last) = committed else { return true };
    // A divergent *uncommitted* suffix is normal. Only the core decides
    // whether to truncate that tail and install a later committed image.
    last.cmp(&id) == last.index().cmp(&id.index())
        && (last.index() < id.index() || covered.is_none_or(|old| old == id))
}

pub(super) async fn receive(
    raft: &Server,
    map: &PeerMap,
    source: u64,
    peer: &ControlPeer,
    part: Piece,
) -> io::Result<Value> {
    let bus = map.routed.as_ref().ok_or_else(|| err("no enrolled bus"))?;
    let header = part.header.clone();
    let id = checkpoint::position(&header.meta)?;
    if !checkpoint::supported(&map.group)
        || map.local == source
        || !part.owned_by(source)
        || header.vote.leader_id.term < id.committed_leader_id().term
        || header.meta.last_membership != checkpoint::membership(&map.members)?
    {
        return Err(err("snapshot sender, term or membership mismatch"));
    }
    let end = part
        .offset
        .checked_add(part.bytes.len())
        .ok_or_else(|| err("snapshot offset overflow"))?;
    let complete = bus
        .incoming
        .lock()
        .unwrap()
        .push(source, peer.clone(), part, Clock::now())?;
    let Some(bytes) = complete else {
        return Ok(serde_json::to_value(Progress::Next(end))?);
    };
    // Reject a mismatched image before asking the core to advance any
    // replication progress. The state machine rechecks at publication.
    let group = map.group.clone();
    let (bytes, decoded) = tokio::task::spawn_blocking(move || {
        checkpoint::decode(&group, &bytes).map(|(meta, _)| (bytes, meta))
    })
    .await
    .map_err(err)??;
    if decoded != header.meta || !bus.current(peer) {
        return Err(err("snapshot context changed"));
    }
    let (committed, covered, selected) = raft
        .with_raft_state(move |state| {
            (
                state.local_committed().copied(),
                state.log_ids.get(id.index()),
                state.snapshot_meta.last_log_id,
            )
        })
        .await
        .map_err(err)?;
    if !compatible(id, committed, covered) {
        return Err(err("conflicting snapshot position"));
    }
    if selected == Some(id) {
        let known = raft
            .get_snapshot()
            .await
            .map_err(err)?
            .ok_or_else(|| err("missing selected snapshot"))?;
        if known.meta != decoded || known.snapshot != bytes {
            return Err(err("competing snapshots for a single log id"));
        }
    }
    let response = raft
        .install_full_snapshot(
            header.vote,
            Snapshot {
                meta: header.meta,
                snapshot: bytes,
            },
        )
        .await
        .map_err(err)?;
    Ok(serde_json::to_value(Progress::Installed(response))?)
}
#[cfg(test)]
mod tests {
    use super::*;

    fn pieces(data: &[u8]) -> Vec<Piece> {
        let nodes = (1..=3)
            .map(|i| (i, BasicNode::new(format!("127.0.0.1:600{i}"))))
            .collect();
        let header = Header {
            vote: Vote::new_committed(4, 1),
            meta: Meta {
                last_log_id: Some(Id::new_term_index(3, 128)),
                last_membership: checkpoint::membership(&nodes).unwrap(),
            },
            total: data.len(),
            sha256: Sha256::digest(data).into(),
        };
        data.chunks(BLOCK)
            .enumerate()
            .map(|(i, bytes)| Piece {
                header: header.clone(),
                offset: i * BLOCK,
                bytes: bytes.to_vec(),
            })
            .collect()
    }

    #[test]
    fn receiving_must_check_the_commit_even_before_it_is_applied() {
        let committed = Some(Id::new_term_index(2, 6));
        let earlier = Some(Id::new_term_index(1, 3));
        assert!(compatible(Id::new_term_index(1, 3), committed, earlier));
        assert!(compatible(Id::new_term_index(2, 6), committed, committed));
        assert!(compatible(
            Id::new_term_index(3, 7),
            committed,
            Some(Id::new_term_index(2, 7))
        ));
        for (term, index) in [(3, 6), (2, 3), (4, 5), (1, 7), (1, 6)] {
            let local = if index == 3 { earlier } else { None };
            assert!(!compatible(
                Id::new_term_index(term, index),
                committed,
                local
            ));
        }
    }

    #[test]
    fn transfer_larger_than_a_frame_completes_only_at_the_verified_end() {
        let data = vec![255; MAX_FRAME + 29];
        let mut rx = Incoming::<u64>::default();
        let now = Clock::now();
        let mut parts = pieces(&data);
        let end = parts.pop().unwrap();
        for part in parts {
            let frame = serde_json::to_vec(&Request::SnapshotPart(Box::new(part.clone()))).unwrap();
            assert!(frame.len() < MAX_FRAME);
            assert!(rx.push(1, 7, part, now).unwrap().is_none());
        }
        assert_eq!(rx.push(1, 7, end.clone(), now).unwrap(), Some(data));
        assert!(rx.push(1, 7, end, now).is_err());
        assert!(rx.0.is_empty());
    }

    #[test]
    fn mixed_partial_expired_and_damaged_snapshots_are_never_completed() {
        let mut rx = Incoming::<u64>::default();
        let now = Clock::now();
        let p = pieces(&vec![127; BLOCK * 2 + 1]);
        assert!(rx.push(2, 8, p[0].clone(), now).is_err());
        let mut wrong = p[0].clone();
        wrong.header.vote = Vote::new(4, 1);
        assert!(rx.push(1, 8, wrong, now).is_err());
        for total in [0, MAX_SNAPSHOT + 1] {
            let mut invalid = p[0].clone();
            invalid.header.total = total;
            assert!(rx.push(1, 8, invalid, now).is_err());
        }
        assert!(rx.push(1, 8, p[1].clone(), now).is_err());
        for reason in [
            "missing", "session", "expired", "term", "short", "repeat", "digest",
        ] {
            assert!(rx.push(1, 8, p[0].clone(), now).unwrap().is_none());
            let mut part = p[1].clone();
            let mut peer = 8;
            let mut at = now;
            match reason {
                "missing" => part = p[2].clone(),
                "session" => peer += 1,
                "expired" => at += LIFETIME,
                "term" => part.header.vote = Vote::new_committed(5, 1),
                "short" => {
                    part.bytes.pop();
                }
                "repeat" => assert!(rx.push(1, 8, part.clone(), now).unwrap().is_none()),
                "digest" => {
                    assert!(rx.push(1, 8, part.clone(), now).unwrap().is_none());
                    part = p[2].clone();
                    part.bytes[0] ^= 1;
                }
                _ => unreachable!(),
            }
            assert!(rx.push(1, peer, part, at).is_err(), "{reason}");
            assert!(rx.0.is_empty(), "{reason}");
        }
    }
}
