// SPDX-License-Identifier: Apache-2.0
//! Enrolled local and provisioned private catalogs have a durable snapshot sink.
//! Fixed v2 and laboratory machines keep their original storage and RPC policy.
use super::{
    durable::{
        checkpoint::{self, Selection},
        Store,
    },
    PeerMap, Server,
};
use crate::{invalid, Applied, Builder, Machine, Membership, Meta, Snapshot};
use nats_rust_jetstream::replica::Replica;
use std::{io, sync::Arc};

#[derive(Clone)]
pub(crate) struct Binding {
    log: Store,
    local: u64,
    group: String,
    members: Membership,
}

fn copy(meta: &Meta, bytes: &[u8]) -> Snapshot {
    Snapshot {
        meta: meta.clone(),
        snapshot: bytes.to_vec(),
    }
}

impl Binding {
    pub(super) async fn attach(
        map: &PeerMap,
        log: &mut Store,
        machine: &mut Machine,
    ) -> super::Result<()> {
        use openraft::{
            storage::{RaftLogStorage, RaftStateMachine},
            StorageHelper,
        };
        let binding = Self {
            log: log.clone(),
            local: map.local,
            group: map.group.clone(),
            members: checkpoint::membership(&map.members)?,
        };
        // Startup runs before Server::build. StorageHelper must see both
        // the original snapshot and its applied position, then replay only
        // the committed suffix. Do not rewrite the disk on ordinary open.
        let mut live = machine.0.lock().await;
        if let Some(bytes) = binding.log.selected().await? {
            let (meta, replica) = binding.decode(bytes.clone()).await?;
            live.applied = Applied {
                through: meta.last_log_id,
                membership: meta.last_membership.clone(),
                replica,
            };
            live.snapshot = Some(copy(&meta, &bytes));
            live.subjects
                .send_replace(live.applied.replica.catalog_subjects());
        }
        live.binding = Some(binding.clone());
        drop(live);

        if log.needs_repack().await? {
            // Re-use OpenRaft's replay, including an existing snapshot, before
            // accepting any peer input. Keep every uncommitted entry intact.
            let committed = log.read_committed().await?;
            StorageHelper::<crate::Kind, _, _>::new(log, machine)
                .with_id(map.local)
                .get_initial_state()
                .await?;
            let (applied, members) = machine.applied_state().await?;
            if applied != committed || members != binding.members {
                return Err(
                    invalid("startup replay differs from pinned commit or membership").into(),
                );
            }
            let meta = Meta {
                last_log_id: applied,
                last_membership: members,
            };
            let mut live = machine.0.lock().await;
            let data = checkpoint::encode(&binding.group, &meta, &live.applied.replica)?;
            log.select(
                binding.group.clone(),
                meta.clone(),
                data.clone(),
                Selection::Repack,
            )
            .await?;
            live.snapshot = Some(Snapshot {
                meta,
                snapshot: data,
            });
        }
        Ok(())
    }

    // Coalesce byte pressure independently of the regular log-count policy.
    // The lifecycle select drops this future on stop, with no detached task.
    pub(super) async fn monitor(node: &Server, machine: &Machine) -> super::Result<()> {
        let binding = machine.0.lock().await.binding.clone();
        let Some(mut bound) = binding else {
            return std::future::pending().await;
        };
        loop {
            let id = bound.log.pressure().await?;
            node.wait(None)
                .applied_index_at_least(Some(id.index()), "large log applied")
                .await?;
            node.trigger().snapshot().await?;
        }
    }

    async fn decode(&self, bytes: Arc<Vec<u8>>) -> io::Result<(Meta, Replica)> {
        let group = self.group.clone();
        let (meta, replica) =
            tokio::task::spawn_blocking(move || checkpoint::decode(&group, &bytes))
                .await
                .map_err(io::Error::other)??;
        if meta.last_membership != self.members {
            return Err(invalid("snapshot differs from enrolled membership"));
        }
        Ok((meta, replica))
    }

    pub(crate) async fn build(&self, builder: &Builder, meta: Meta) -> io::Result<Snapshot> {
        let id = checkpoint::position(&meta)?;
        if self.members != meta.last_membership {
            return Err(invalid(
                "builder membership differs from enrolled membership",
            ));
        }
        let data = checkpoint::encode(&self.group, &meta, &builder.state.replica)?;
        // Construction can race a later apply or a received snapshot. A
        // stale builder must never displace a newer durable selection.
        let mut live = builder.machine.0.lock().await;
        if let Some(old) = &live.snapshot {
            let prior = checkpoint::position(&old.meta)?;
            if prior == id && old.snapshot != data {
                return Err(invalid("conflicting snapshots at the same position"));
            }
            if prior.cmp(&id) != prior.index().cmp(&id.index()) {
                return Err(invalid("inconsistent snapshot builder position"));
            }
            if prior >= id {
                return Ok(copy(&old.meta, &old.snapshot));
            }
        }
        if live.applied.through.is_none_or(|p| {
            p < id || p.index() < id.index() || (p.index() == id.index() && p != id)
        }) {
            return Err(invalid("snapshot beyond applied state"));
        }
        self.log
            .select(
                self.group.clone(),
                meta.clone(),
                data.clone(),
                Selection::Build,
            )
            .await?;
        live.snapshot = Some(copy(&meta, &data));
        Ok(Snapshot {
            meta,
            snapshot: data,
        })
    }

    pub(crate) async fn install(
        &self,
        machine: &Machine,
        expected: &Meta,
        data: Vec<u8>,
    ) -> io::Result<()> {
        let data = Arc::new(data);
        let (meta, replica) = self.decode(data.clone()).await?;
        let id = checkpoint::position(&meta)?;
        if &meta != expected {
            return Err(invalid(
                "snapshot does not match announced log id and membership",
            ));
        }
        let mut live = machine.0.lock().await;
        if let Some(last) = live.applied.through {
            if last == id {
                if live.applied.membership != meta.last_membership
                    || live.applied.replica.checkpoint()? != replica.checkpoint()?
                {
                    return Err(invalid("conflicting equal-position application"));
                }
            } else if last >= id || last.index() >= id.index() {
                return Err(invalid("received snapshot behind application"));
            }
        }
        // No success and no consumer wakeup until sync + atomic replace +
        // directory sync have completed under this voter's original lease.
        self.log
            .select(
                self.group.clone(),
                meta.clone(),
                (*data).clone(),
                Selection::Install,
            )
            .await?;
        live.snapshot = Some(copy(&meta, &data));
        live.applied = Applied {
            through: Some(id),
            membership: meta.last_membership,
            replica,
        };
        live.subjects
            .send_replace(live.applied.replica.catalog_subjects());
        println!(
            "{}",
            serde_json::json!({"phase":"installed_route_snapshot","pid":std::process::id(),
            "voter":self.local, "applied":id, "bytes":data.len()})
        );
        Ok(())
    }
}
