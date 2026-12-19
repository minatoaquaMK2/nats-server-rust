// SPDX-License-Identifier: Apache-2.0
//! Optional current-engine application adapter, independent of broker startup.
#[cfg(feature = "native")]
extern crate self as nats_openraft_apply;
#[cfg(feature = "native")]
pub mod native;
use nats_rust_jetstream::replica::{Command, Replica};
use openraft::BasicNode;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Request {
    pub proposed_ns: u64,
    pub operation: Command,
}

impl std::fmt::Display for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JetStream apply at {}", self.proposed_ns)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub result: Option<Result<Value, Value>>,
}

openraft::declare_raft_types!(
    pub Kind: D=Request, R=Receipt, NodeId=u64, Node=BasicNode,
    LeaderId=openraft::impls::leader_id_std::LeaderId<u64,u64>
);

use futures_util::{Stream, TryStreamExt};
use openraft::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::{EntryPayload, OptionalSend, RaftSnapshotBuilder};
use std::{io, sync::Arc};
use tokio::sync::Mutex;

pub type Id = LogIdOf<Kind>;
pub type Meta = SnapshotMetaOf<Kind>;
pub type Membership = StoredMembershipOf<Kind>;
pub type Snapshot = SnapshotOf<Kind, Vec<u8>>;

#[derive(Clone, Default)]
struct Applied {
    through: Option<Id>,
    membership: Membership,
    replica: Replica,
}
#[derive(Serialize, Deserialize)]
struct Frozen {
    meta: Meta,
    state: Vec<u8>,
}

#[derive(Default)]
struct Memory {
    applied: Applied,
    snapshot: Option<Snapshot>,
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    binding: Option<native::compaction::Binding>,
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    subjects: tokio::sync::watch::Sender<nats_rust_jetstream::replica::CatalogSubjects>,
}

/// In-memory state machine. Not used by the normal file store. Its host must
/// retain the backing log or a snapshot for recovery before using truncation.
#[derive(Clone, Default)]
pub struct Machine(Arc<Mutex<Memory>>);

pub struct Builder {
    state: Applied,
    machine: Machine,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn copy_snapshot(s: &Snapshot) -> Snapshot {
    Snapshot {
        meta: s.meta.clone(),
        snapshot: s.snapshot.clone(),
    }
}

impl RaftSnapshotBuilder<Kind> for Builder {
    type SnapshotData = Vec<u8>;
    async fn build_snapshot(&mut self) -> io::Result<Snapshot> {
        let meta = Meta {
            last_log_id: self.state.through.clone(),
            last_membership: self.state.membership.clone(),
        };
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        {
            let binding = self.machine.0.lock().await.binding.clone();
            if let Some(binding) = binding {
                return binding.build(self, meta).await;
            }
        }
        let image = Frozen {
            meta: meta.clone(),
            state: self.state.replica.checkpoint()?,
        };
        let data = serde_json::to_vec(&image).map_err(io::Error::other)?;
        let mut live = self.machine.0.lock().await;
        if let Some(existing) = &live.snapshot {
            if existing.meta.last_log_id >= meta.last_log_id {
                return Ok(copy_snapshot(existing));
            }
        }
        let snapshot = Snapshot {
            meta,
            snapshot: data,
        };
        live.snapshot = Some(copy_snapshot(&snapshot));
        Ok(snapshot)
    }
}

impl RaftStateMachine<Kind> for Machine {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Builder;
    async fn applied_state(&mut self) -> io::Result<(Option<Id>, Membership)> {
        let live = self.0.lock().await;
        Ok((
            live.applied.through.clone(),
            live.applied.membership.clone(),
        ))
    }
    async fn get_snapshot_builder(&mut self) -> Builder {
        Builder {
            state: self.0.lock().await.applied.clone(),
            machine: self.clone(),
        }
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Kind>>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let mut live = self.0.lock().await;
            let state = &mut live.applied;
            let expected = match &state.through {
                None => 0,
                Some(last) => last
                    .index()
                    .checked_add(1)
                    .ok_or_else(|| invalid("application index exhausted"))?,
            };
            if entry.log_id.index() != expected
                || state
                    .through
                    .as_ref()
                    .is_some_and(|last| last >= &entry.log_id)
            {
                return Err(invalid("out-of-order application"));
            }
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            let changes_subjects = matches!(&entry.payload, EntryPayload::Normal(req)
                if matches!(req.operation, Command::Create { .. } | Command::Delete { .. }));
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            let may_unblock = matches!(&entry.payload, EntryPayload::Normal(req)
                if matches!(req.operation, Command::Publish { .. } | Command::Consumer {
                    op: nats_rust_jetstream::replica::ConsumerOp::Ack { .. }
                        | nats_rust_jetstream::replica::ConsumerOp::Delete, ..
                }));
            let result = match entry.payload {
                EntryPayload::Normal(req) => {
                    Some(state.replica.apply(req.proposed_ns, &req.operation))
                }
                EntryPayload::Membership(m) => {
                    state.membership = Membership::new(Some(entry.log_id.clone()), m);
                    None
                }
                EntryPayload::Blank => None,
            };
            state.through = Some(entry.log_id);
            // Replace the applied patterns before releasing the response.
            // Deletion also wakes parked pulls to recheck their consumer.
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            if matches!(result, Some(Ok(_))) {
                if changes_subjects {
                    live.subjects
                        .send_replace(live.applied.replica.catalog_subjects());
                } else if may_unblock {
                    // The watch version wakes parked requests. It conveys no
                    // message, position, quorum proof or authority to deliver.
                    live.subjects.send_modify(|_| {});
                }
            }
            drop(live);
            if let Some(responder) = responder {
                responder.send(Receipt { result });
            }
        }
        Ok(())
    }
    async fn install_snapshot(&mut self, meta: &Meta, data: Vec<u8>) -> io::Result<()> {
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        {
            let binding = self.0.lock().await.binding.clone();
            if let Some(binding) = binding {
                return binding.install(self, meta, data).await;
            }
        }
        let frozen: Frozen = serde_json::from_slice(&data).map_err(io::Error::other)?;
        if &frozen.meta != meta {
            return Err(invalid("snapshot position/membership mismatch"));
        }
        let replica = Replica::restore(&frozen.state)?;
        let mut live = self.0.lock().await;
        if replica.is_catalog() != live.applied.replica.is_catalog() {
            return Err(invalid("snapshot belongs to a different replica profile"));
        }
        if let Some(last) = &live.applied.through {
            let incoming = meta
                .last_log_id
                .as_ref()
                .ok_or_else(|| invalid("snapshot without position"))?;
            if incoming.index() < last.index()
                || incoming < last
                || (incoming.index() == last.index()
                    && (incoming != last
                        || meta.last_membership != live.applied.membership
                        || frozen.state != live.applied.replica.checkpoint()?))
            {
                return Err(invalid(
                    "snapshot cannot replace newer or conflicting application state",
                ));
            }
        }
        live.applied = Applied {
            through: meta.last_log_id.clone(),
            membership: meta.last_membership.clone(),
            replica,
        };
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        live.subjects.send_replace(live.applied.replica.catalog_subjects());
        live.snapshot = Some(Snapshot {
            meta: meta.clone(),
            snapshot: data,
        });
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        Ok(self.0.lock().await.snapshot.as_ref().map(copy_snapshot))
    }
}

pub mod disk;

#[cfg(feature = "r3-cli")]
impl Machine {
    pub fn catalog() -> Self {
        Self(Arc::new(Mutex::new(Memory {
            applied: Applied { replica: Replica::catalog(), ..Default::default() },
            ..Default::default()
        })))
    }
    pub async fn catalog_matches(&self, subject: &str) -> bool {
        self.0.lock().await.applied.replica.catalog_matches(subject)
    }
    /// Keep the reply, applied identity and membership in one lock interval.
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    pub async fn catalog_info(
        &self,
        stream: &str,
        consumer: Option<&str>,
        observed_ns: u64,
    ) -> Option<(Id, Membership, Result<Value, Value>)> {
        let state = &self.0.lock().await.applied;
        let log = state.through?;
        if !state.replica.is_catalog() {
            return None;
        }
        Some((
            log,
            state.membership.clone(),
            state.replica.catalog_info(stream, consumer, observed_ns),
        ))
    }

    /// Inspect an isolated, replayed machine before run(). Never a client read.
    pub async fn startup_evidence(&self, name: &str) -> io::Result<Value> {
        self.replay_evidence(Some(name)).await
    }
    pub async fn catalog_startup_evidence(&self) -> io::Result<Value> {
        self.replay_evidence(None).await
    }
    async fn replay_evidence(&self, name: Option<&str>) -> io::Result<Value> {
        use sha2::{Digest,Sha256};
        let guard = self.0.lock().await;
        let applied = &guard.applied;
        let bytes = applied.replica.checkpoint()?;
        let image: Value = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        let sample_stream = |stream: &Value| {
            let hash = |v: &str| format!("{:x}", Sha256::digest(v.as_bytes()));
            let first = stream["messages"].as_object().and_then(|rows| {
                rows.iter()
                    .filter_map(|(k, v)| Some((k.parse::<u64>().ok()?, v)))
                    .min_by_key(|(n, _)| *n)
            });
            let sample = first.map(|(seq,m)| {
            let dedup = stream["dedup"].as_object().and_then(|ids| ids.iter().find(|(_,p)| p[0].as_u64() == Some(seq)).map(|(k,_)| hash(k)));
            serde_json::json!({"seq": seq, "body_b64_sha256": m["data"].as_str().map(hash), "id_sha256":dedup})
        });
            let mut row = serde_json::json!({"last_seq":stream["seq"], "sample":sample});
            // A local diagnostic before attaching routes. Never expose tickets,
            // inboxes or payloads, and never serve this view as a client read.
            if let Some(consumers) = stream["consumers"].as_object() {
                for (name, c) in consumers {
                    let (Some(seq), Some(cursor), Some(pending)) = (
                        stream["seq"].as_u64(),
                        c["cursor"].as_u64(),
                        c["pending"].as_object(),
                    ) else {
                        continue;
                    };
                    row["consumers"][name] = serde_json::json!({
                        "delivered": [c["delivery"], cursor],
                        "ack_floor": [c["floor"], c["stream_floor"]],
                        "num_ack_pending": pending.len(),
                        "num_pending": seq.saturating_sub(cursor),
                    });
                }
            }
            row
        };
        let mut evidence = serde_json::json!({"phase":"pre_network_replay", "pid":std::process::id(), "applied":applied.through, "voters":applied.membership.voter_ids().collect::<Vec<_>>(), "image_sha256":format!("{:x}",Sha256::digest(&bytes))});
        let streams = &image["state"]["streams"];
        if let Some(name) = name {
            let mut row = sample_stream(&streams[name]);
            evidence["last_seq"] = row["last_seq"].take();
            evidence["sample"] = row["sample"].take();
        } else {
            let streams = streams.as_object().ok_or_else(|| invalid("missing replayed streams"))?;
            evidence["streams"] = Value::Object(streams.iter().map(|(name, stream)| (name.clone(), sample_stream(stream))).collect());
        }
        Ok(evidence)
    }
}
