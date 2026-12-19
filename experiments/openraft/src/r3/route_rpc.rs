// SPDX-License-Identifier: Apache-2.0
//! Rust-only request/reply multiplexing over authenticated broker routes.
//! No forwarding retries, fallback sockets, or client subscription dependency.
use super::{err, handle, PeerMap, Request, Server};
use nats_rust_routes::{ControlChannel, ControlPeer, Routes};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const MAX_INFLIGHT: usize = 32;

#[derive(Serialize, Deserialize)]
enum Packet {
    Request(u64, Request),
    Response(u64, Result<Value, String>),
}

type Reply = oneshot::Sender<Result<Value, String>>;
#[derive(Default)]
pub(crate) struct Bus {
    routes: OnceLock<Routes>,
    #[cfg(feature = "native")]
    pub(super) admission: super::handoff::Admission,
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    pub(super) incoming: Mutex<super::transfer::Incoming>,
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    pub(super) progress: super::metadata::Reports,
    next: Mutex<u64>,
    pending: Mutex<BTreeMap<u64, (ControlPeer, Reply)>>,
}

// A caller can disappear at a deadline or when OpenRaft cancels replication.
// In either case release the in-flight slot immediately.
struct Waiter<'a>(&'a Bus, u64);
impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.0.pending.lock().unwrap().remove(&self.1);
    }
}

impl Bus {
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    pub(super) fn last_request(&self) -> u64 {
        *self.next.lock().unwrap()
    }

    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    pub(super) fn current(&self, peer: &ControlPeer) -> bool {
        self.routes
            .get()
            .and_then(|r| r.control_peer(peer.server_id()))
            .as_ref()
            == Some(peer)
    }

    pub(super) async fn call<T: DeserializeOwned>(&self, key: &str, req: Request) -> io::Result<T> {
        let routes = self
            .routes
            .get()
            .ok_or_else(|| err("route backend starting"))?;
        let peer = routes
            .control_peer(key)
            .ok_or_else(|| err("routed voter unavailable"))?;
        let id = {
            let mut next = self.next.lock().unwrap();
            *next = next
                .checked_add(1)
                .ok_or_else(|| err("route request IDs exhausted"))?;
            *next
        };
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending.lock().unwrap();
            if pending.len() >= MAX_INFLIGHT {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            pending.insert(id, (peer.clone(), tx));
        }
        let _guard = Waiter(self, id);
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        let heartbeat = match &req {
            Request::Append(p) if p.entries.is_empty() => Some(p.vote.leader_id.term),
            _ => None,
        };
        let data = serde_json::to_vec(&Packet::Request(id, req))?;
        routes.send_control(&peer, &data)?;
        let result = rx.await.map_err(err)?.map_err(err)?;
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        if let Some(term) = heartbeat {
            self.progress.record(peer, id, term, &result);
        }
        serde_json::from_value(result).map_err(err)
    }

    pub(crate) fn attach(
        self: Arc<Self>,
        channel: ControlChannel,
        map: PeerMap,
        raft: Server,
    ) -> io::Result<JoinHandle<()>> {
        let ControlChannel { routes, mut inbox } = channel;
        self.routes
            .set(routes.clone())
            .map_err(|_| err("duplicate route attachment"))?;
        let ids: BTreeMap<_, _> = map
            .trusted
            .iter()
            .map(|(i, k)| (k.public_key(), *i))
            .collect();
        Ok(tokio::spawn(async move {
            let mut tasks = JoinSet::new();
            loop {
                tokio::select! {
                    Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
                    packet = inbox.recv() => {
                        let Some(packet) = packet else { break; };
                        let Some(&source) = ids.get(packet.from.server_id()) else { continue; };
                        if source == map.local || routes.control_peer(packet.from.server_id()).as_ref()!=Some(&packet.from) {
                            continue;
                        }
                        let Ok(msg) = serde_json::from_slice::<Packet>(&packet.payload) else { continue; };
                        match msg {
                            Packet::Response(id,reply) => {
                                let mut pending = self.pending.lock().unwrap();
                                if pending.get(&id).is_some_and(|(peer,_)| peer==&packet.from) {
                                    if let Some((_,tx)) = pending.remove(&id) {
                                        let _ = tx.send(reply);
                                    }
                                }
                            }
                            Packet::Request(id, req) => {
                                if tasks.len() >= MAX_INFLIGHT || !owned_by(source, &req) { continue; }
                                // Continue consuming responses while this task waits for
                                // quorum, including replies to a nested Applied barrier.
                                let routes=routes.clone();
                                let map=map.clone();
                                let raft=raft.clone();
                                tasks.spawn(async move {
                                    let process = async {
                                        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
                                        if let Request::SnapshotPart(part) = req {
                                            return super::transfer::receive(&raft, &map, source, &packet.from, *part)
                                                .await.map_err(|e| e.to_string());
                                        }
                                        handle(&raft,&map,source,req).await
                                    };
                                    let result=timeout(Duration::from_secs(4),process).await;
                                    if let Ok(answer)=result {
                                        if let Ok(buf)=serde_json::to_vec(&Packet::Response(id,answer)) {
                                            let _=routes.send_control(&packet.from,&buf);
                                        }
                                    }
                                });
                            }
                        }
                    }
                }
            }
        }))
    }
}

// Never accept a vote or an append on behalf of a different pinned server.
// The older laboratory install RPC is never admitted on broker routes.
fn owned_by(source: u64, req: &Request) -> bool {
    match req {
        Request::Append(a) => a.vote.leader_id.voted_for == source,
        Request::Vote(v) | Request::PreVote(v) => v.vote.leader_id.voted_for == source,
        #[cfg(feature = "native")]
        Request::TransferLeader(t) => {
            t.from_leader().is_committed()
                && t.from_leader().leader_id.voted_for == source
                && *t.to_node_id() != source
        }
        #[cfg(feature = "native")]
        Request::PrepareTransfer { leader, .. } => *leader == source,
        #[cfg(feature = "native")]
        Request::HandoffReady(_) => true,
        Request::Install(..) => false,
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        Request::SnapshotPart(part) => part.owned_by(source),
        Request::Forward(_) | Request::Applied(_) | Request::CatalogSubject(_) => true,
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        Request::ConfirmQuorum(_) | Request::ReadInfo(..) => true,
    }
}
