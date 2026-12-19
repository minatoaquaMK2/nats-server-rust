// SPDX-License-Identifier: Apache-2.0
//! A fresh leader ReadIndex per INFO. No leases, retries or follower reads.
#[path = "metadata/decision.rs"]
mod decision;
#[path = "metadata/progress.rs"]
mod progress;
pub(super) use progress::{attach, reported, Reports};
#[cfg(test)]
#[path = "metadata/tests.rs"]
mod tests;

use super::{
    cluster_view, enrolled_target, read_index, ApplyResult, Command, ConsumerOp, Id, PeerMap,
    Request, Server, INGRESS_LIMIT,
};
use decision::{Leader, Position};
use nats_rust_jetstream::replica::IngressReply;
use openraft::async_runtime::watch::WatchReceiver;
use serde::{Deserialize, Serialize};
use tokio::time::timeout;

#[derive(Serialize, Deserialize)]
pub(crate) struct Query {
    stream: String,
    consumer: Option<String>,
}

fn position(log: Id) -> Position {
    Position {
        term: log.committed_leader_id().term,
        index: log.index(),
    }
}

fn leader(raft: &Server, map: &PeerMap) -> Option<Leader> {
    let rx = raft.metrics();
    let m = rx.borrow_watched();
    identify(&m, map)
}

fn identify(m: &openraft::RaftMetrics<super::Kind>, map: &PeerMap) -> Option<Leader> {
    let (id, term) = enrolled_target(m, map)?;
    (map.forward
        && map
            .scope
            .as_ref()
            .is_some_and(|s| s.stream.is_none() && s.names.keys().eq(map.members.keys()))
        && map.trusted.keys().eq(map.members.keys())
        && m.vote.is_committed()
        && m.vote.leader_id.voted_for == id
        && m.vote.leader_id.term == term)
        .then_some(Leader { id, term })
}

impl Query {
    pub(crate) fn from_command(command: &Command) -> Option<Self> {
        match command {
            Command::Info { name } => Some(Self {
                stream: name.clone(),
                consumer: None,
            }),
            Command::Consumer {
                stream,
                name,
                op: ConsumerOp::Info,
            } => Some(Self {
                stream: stream.clone(),
                consumer: Some(name.clone()),
            }),
            _ => None,
        }
    }

    pub(crate) async fn read(self, raft: &Server, map: &PeerMap) -> IngressReply {
        let request = async {
            let target = leader(raft, map)?;
            if target.id == map.local {
                self.here(raft, map, target.term).await
            } else {
                let rpc = Request::ReadInfo(target.term, self);
                let reply: Option<ApplyResult> =
                    map.call(target.id, rpc, INGRESS_LIMIT).await.ok()?;
                target.finish(leader(raft, map), reply?)
            }
        };
        match timeout(INGRESS_LIMIT, request).await {
            Ok(Some(answer)) => IngressReply::Handled(answer),
            _ => IngressReply::Unresolved,
        }
    }

    pub(super) async fn here(self, raft: &Server, map: &PeerMap, term: u64) -> Option<ApplyResult> {
        let expected = Leader {
            id: map.local,
            term,
        };
        if !expected.current(leader(raft, map)) {
            return None;
        }
        let start = map.routed.as_ref()?.last_request();
        let read = read_index(raft).await.map(position);
        let floor = expected.authorize(read, leader(raft, map))?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?;
        let ns = u64::try_from(now.as_nanos()).ok()?;
        let (through, members, mut result) = raft
            .with_state_machine(move |sm| {
                Box::pin(async move {
                    sm.catalog_info(&self.stream, self.consumer.as_deref(), ns)
                        .await
                })
            })
            .await
            .ok()??;
        let roster = super::super::durable::checkpoint::membership(&map.members).ok()?;
        if !floor.covered_by(position(through), members == roster) {
            return None;
        }
        if let Ok(body) = &mut result {
            // A concurrent write can have advanced this image past ReadIndex.
            // Ask each peer about the actual image used for the response.
            body["cluster"] = cluster_view(raft, map, map.scope.as_ref()?, through, Some(start))
                .await
                .ok()?;
        }
        expected.finish(leader(raft, map), result)
    }
}
