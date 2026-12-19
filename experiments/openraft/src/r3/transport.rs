// SPDX-License-Identifier: Apache-2.0
//! Signed loopback transport for Raft RPCs and opt-in one-hop ingress.
//! Fixed, ephemeral voter identities. No external listeners.
use super::Server;
#[cfg(feature = "native")]
#[path = "handoff.rs"]
pub(super) mod handoff;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
#[path = "metadata.rs"]
pub(super) mod metadata;
#[cfg(feature = "r3-cli")]
#[path = "route_rpc.rs"]
pub(super) mod route_rpc;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
#[path = "transfer.rs"]
mod transfer;
use nats_openraft_apply::{Id, Kind, Meta, Request as Apply, Snapshot};
use nats_rust_jetstream::replica::{Command, ConsumerOp};
type Vote = openraft::alias::VoteOf<Kind>;
use nkeys::KeyPair;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse, VoteRequest,
    VoteResponse,
};
use openraft::{BasicNode, Instant, OptionalSend};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeMap, future::Future, io, sync::Arc, time::Duration};
use tokio::time::timeout;
#[cfg(any(test, feature = "lab-rpc"))]
use std::net::SocketAddr;
#[cfg(any(test, feature = "lab-rpc"))]
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};

#[cfg(any(test, feature = "lab-rpc"))]
const MAX_FRAME: usize = 3 * 1024 * 1024;
#[cfg(any(test, feature = "lab-rpc"))]
const PROTOCOL: &str = "openraft-local/3";
const INGRESS_LIMIT: Duration = Duration::from_secs(3);
#[derive(Clone)]
pub(super) struct Scope {
    pub cluster: String,
    pub stream: Option<String>,
    pub names: BTreeMap<u64, String>,
}
#[derive(Clone)]
pub(super) struct PeerMap {
    #[cfg(feature = "r3-cli")]
    pub routed: Option<Arc<route_rpc::Bus>>,
    pub local: u64,
    pub forward: bool,
    pub scope: Option<Arc<Scope>>,
    pub group: String,
    #[cfg(any(test, feature = "lab-rpc"))]
    pub own: Arc<KeyPair>,
    pub trusted: Arc<BTreeMap<u64, KeyPair>>,
    pub members: Arc<BTreeMap<u64, BasicNode>>,
}

fn err(reason: impl ToString) -> io::Error {
    io::Error::other(reason.to_string())
}
#[cfg(any(test, feature = "lab-rpc"))]
fn parse_addr(addr: &str) -> io::Result<SocketAddr> {
    let ip: SocketAddr = addr.parse().map_err(err)?;
    if !ip.ip().is_loopback() || ip.port() == 0 {
        return Err(err("peer endpoint must remain local"));
    }
    Ok(ip)
}

#[cfg(any(test, feature = "lab-rpc"))]
#[derive(Serialize, Deserialize)]
struct Frame<T> {
    version: String,
    group: String,
    from: u64,
    to: u64,
    correlation: u128,
    body: T,
}

#[cfg(any(test, feature = "lab-rpc"))]
async fn send<T: Serialize>(s: &mut TcpStream, f: Frame<T>, local: &PeerMap) -> io::Result<()> {
    let payload = serde_json::to_vec(&f).map_err(err)?;
    if payload.is_empty() || payload.len() > MAX_FRAME {
        return Err(err("outgoing peer budget"));
    }
    let sig = local.own.sign(&payload).map_err(err)?;
    s.write_u32(payload.len() as u32).await?;
    s.write_all(&sig).await?;
    s.write_all(&payload).await
}
#[cfg(any(test, feature = "lab-rpc"))]
async fn recv<T: DeserializeOwned>(s: &mut TcpStream, map: &PeerMap) -> io::Result<Frame<T>> {
    let n = s.read_u32().await? as usize;
    if n == 0 || n > MAX_FRAME {
        return Err(err("incoming peer budget"));
    }
    let mut sig = [0; 64];
    s.read_exact(&mut sig).await?;
    let mut raw = vec![0; n];
    s.read_exact(&mut raw).await?;
    let f: Frame<T> = serde_json::from_slice(&raw).map_err(err)?;
    if f.version != PROTOCOL
        || f.group != map.group
        || f.to != map.local
        || f.from == map.local
        || !map
            .trusted
            .get(&f.from)
            .is_some_and(|k| k.verify(&raw, &sig).is_ok())
    {
        return Err(err("wrong peer identity or group"));
    }
    Ok(f)
}
impl PeerMap {
    #[cfg(any(test, feature = "lab-rpc"))]
    fn frame<T>(&self, to: u64, correlation: u128, body: T) -> Frame<T> {
        Frame {
            version: PROTOCOL.into(),
            group: self.group.clone(),
            from: self.local,
            to,
            correlation,
            body,
        }
    }
    async fn call<T: DeserializeOwned>(
        &self,
        target: u64,
        req: Request,
        limit: Duration,
    ) -> Result<T, RPCError<Kind>> {
        #[cfg(feature = "r3-cli")]
        let bad = |e: io::Error| RPCError::Unreachable(Unreachable::from_string(e));
        #[cfg(feature = "r3-cli")]
        if let Some(routed) = &self.routed {
            // No fallback to the separate TCP experiment if a route fails.
            let key = self.trusted.get(&target)
                .ok_or_else(|| bad(err("unknown routed voter")))?.public_key();
            return timeout(limit, routed.call(&key, req)).await
                .map_err(|e| bad(err(e)))?.map_err(bad);
        }
        #[cfg(not(any(test, feature = "lab-rpc")))]
        { Err(bad(err("routed transport required"))) }
        #[cfg(any(test, feature = "lab-rpc"))]
        { self.call_lab(target, req, limit).await }
    }

    #[cfg(any(test, feature = "lab-rpc"))]
    async fn call_lab<T: DeserializeOwned>(
        &self,
        target: u64,
        req: Request,
        limit: Duration,
    ) -> Result<T, RPCError<Kind>> {
        let bad = |e: io::Error| RPCError::Unreachable(Unreachable::from_string(e));
        let addr = self
            .members
            .get(&target)
            .ok_or_else(|| bad(err("target is not a pinned voter")))?;
        let peer = parse_addr(&addr.addr).map_err(bad)?;
        let result = timeout(limit, async {
            let mut socket = TcpStream::connect(peer).await?;
            socket.set_nodelay(true)?;
            let sequence = socket.read_u128().await?;
            send(&mut socket, self.frame(target, sequence, req), self).await?;
            let reply: Frame<Result<T, String>> = recv(&mut socket, self).await?;
            if reply.from != target || reply.correlation != sequence {
                return Err(err("response belongs to a different request"));
            }
            reply.body.map_err(err)
        })
        .await
        .map_err(|e| bad(err(e)))?;
        result.map_err(bad)
    }
}

#[derive(Serialize, Deserialize)]
enum Request {
    Append(AppendEntriesRequest<Kind>),
    Vote(VoteRequest<Kind>),
    PreVote(VoteRequest<Kind>),
    #[cfg(feature = "native")]
    TransferLeader(openraft::raft::TransferLeaderRequest<Kind>),
    #[cfg(feature = "native")]
    PrepareTransfer {
        leader: u64,
        term: u64,
    },
    #[cfg(feature = "native")]
    HandoffReady(Id),
    Install(Vote, Meta, Vec<u8>),
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    SnapshotPart(Box<transfer::Piece>),
    Forward(Command),
    #[cfg(feature = "r3-cli")]
    CatalogSubject(String),
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    ConfirmQuorum(u64),
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    ReadInfo(u64, metadata::Query),
    Applied(Id),
}
// Old readers decode the flattened log ID and ignore the optional field.
// Only matched goes back to OpenRaft. Application is a separate observation.
#[derive(Serialize, Deserialize)]
struct Matched {
    #[serde(flatten)]
    matched: Id,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    applied: Option<Id>,
}

#[derive(Serialize, Deserialize)]
enum AppendWire {
    Accepted(Option<Matched>),
    Conflict(Id, Option<Vec<Id>>),
    HigherVote(Vote),
}
impl From<AppendResult<Kind>> for AppendWire {
    fn from(r: AppendResult<Kind>) -> Self {
        match r {
            Ok(id) => Self::Accepted(id.map(|matched| Matched { matched, applied: None })),
            Err(AppendError::Conflict { log_id, hint }) => {
                Self::Conflict(log_id, hint.map(|h| h.log_ids))
            }
            Err(AppendError::HigherVote(v)) => Self::HigherVote(v),
        }
    }
}
impl From<AppendWire> for AppendResult<Kind> {
    fn from(r: AppendWire) -> Self {
        match r {
            AppendWire::Accepted(id) => Ok(id.map(|m| m.matched)),
            AppendWire::Conflict(log_id, hint) => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendWire::HigherVote(v) => Err(AppendError::HigherVote(v)),
        }
    }
}

pub(super) struct ClientPeer {
    map: PeerMap,
    target: u64,
}
impl RaftNetworkFactory<Kind> for PeerMap {
    type Network = ClientPeer;
    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        ClientPeer {
            map: self.clone(),
            target,
        }
    }
}
impl RaftNetworkV2<Kind> for ClientPeer {
    type SnapshotData = Vec<u8>;
    async fn append_entries(
        &mut self,
        p: AppendEntriesRequest<Kind>,
        o: RPCOption,
    ) -> Result<AppendResult<Kind>, RPCError<Kind>> {
        Ok(self
            .map
            .call::<AppendWire>(self.target, Request::Append(p), o.hard_ttl())
            .await?
            .into())
    }
    async fn vote(
        &mut self,
        p: VoteRequest<Kind>,
        o: RPCOption,
    ) -> Result<VoteResponse<Kind>, RPCError<Kind>> {
        self.map
            .call(self.target, Request::Vote(p), o.hard_ttl())
            .await
    }
    async fn pre_vote(
        &mut self,
        p: VoteRequest<Kind>,
        o: RPCOption,
    ) -> Result<VoteResponse<Kind>, RPCError<Kind>> {
        self.map
            .call(self.target, Request::PreVote(p), o.hard_ttl())
            .await
    }
    #[cfg(feature = "native")]
    async fn transfer_leader(
        &mut self,
        req: openraft::raft::TransferLeaderRequest<Kind>,
        option: RPCOption,
    ) -> Result<openraft::raft::TransferLeaderResponse<Kind>, RPCError<Kind>> {
        if self.map.routed.is_none() {
            return Err(RPCError::Unreachable(Unreachable::from_string(
                "no broker route",
            )));
        }
        self.map
            .call(self.target, Request::TransferLeader(req), option.hard_ttl())
            .await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snap: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        o: RPCOption,
    ) -> Result<SnapshotResponse<Kind>, StreamingError<Kind>> {
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        if super::durable::checkpoint::supported(&self.map.group) {
            return tokio::select! {
                closed=cancel=>Err(StreamingError::Closed(closed)),
                result=transfer::send(&self.map, self.target, vote, snap, o.hard_ttl())=>result,
            };
        }
        tokio::select! {
            closed=cancel=>Err(StreamingError::Closed(closed)),
            result=self.map.call(self.target,Request::Install(vote,snap.meta,snap.snapshot),o.hard_ttl())=>Ok(result?),
        }
    }
}
fn val(v: impl Serialize) -> Result<Value, String> {
    serde_json::to_value(v).map_err(|e| e.to_string())
}

type ApplyResult = Result<Value, Value>;

fn unavailable() -> Value {
    json!({"code":503,"err_code":10008,"description":"replica backend unavailable"})
}

// Only the leader that authorized the operation supplies cluster metadata.
// A heartbeat alone is not evidence that a follower applied this stream view.
async fn cluster_view(
    raft: &Server,
    peers: &PeerMap,
    scope: &Scope,
    log: Id,
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))] since: Option<u64>,
) -> Result<Value, Value> {
    let ids = {
        let rx = raft.metrics();
        let state = rx.borrow_watched();
        let ids = state.membership_config.voter_ids().collect::<Vec<_>>();
        if state.current_leader != Some(peers.local)
            || state.current_term != log.committed_leader_id().term
            || ids != scope.names.keys().copied().collect::<Vec<_>>()
        {
            return Err(unavailable());
        }
        ids
    };
    let checks = ids.into_iter().filter(|id| *id != peers.local).map(|id| {
        let log = log.clone();
        async move {
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            if since.is_some_and(|start| metadata::reported(peers, id, start, log)) {
                return (id, Some(true));
            }
            let seen = peers
                .call::<bool>(id, Request::Applied(log), Duration::from_millis(450))
                .await
                .ok();
            (id, seen)
        }
    });
    let seen = futures_util::future::join_all(checks).await;
    let rx = raft.metrics();
    let state = rx.borrow_watched();
    if state.current_leader != Some(peers.local)
        || state.current_term != log.committed_leader_id().term
    {
        return Err(unavailable());
    }
    let mut replicas = Vec::new();
    for (id, confirmed) in seen {
        let mut entry = json!({"name":scope.names[&id],"current":confirmed==Some(true)});
        if let Some(stamp) = state
            .heartbeat
            .as_ref()
            .and_then(|h| h.get(&id))
            .and_then(|s| *s)
        {
            entry["active"] = json!(stamp
                .into_inner()
                .elapsed()
                .as_nanos()
                .min(i64::MAX as u128) as i64);
        }
        replicas.push(entry);
    }
    Ok(json!({"name":scope.cluster, "leader":scope.names[&peers.local], "replicas":replicas}))
}

async fn commit_here(raft: &Server, map: &PeerMap, operation: Command) -> ApplyResult {
    // The enrolled catalog orders stream lifecycles and their durables.
    // A forwarded operation must obey the same scope as local ingress.
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    let catalog = super::durable::checkpoint::supported(&map.group) && map.routed.is_some();
    #[cfg(not(all(target_os = "linux", feature = "local-enrollment")))]
    let catalog = false;
    if matches!(operation, Command::Consumer { .. } | Command::Delete { .. }) && !catalog {
        return Err(unavailable());
    }
    // Only new proposals change scope. A historical Create in a persisted
    // tail may have returned 10026. Replaying it must keep that decision.
    let operation = match operation {
        Command::Consumer {
            stream,
            name,
            op: ConsumerOp::CreateRequest { config },
        } => Command::Consumer {
            stream,
            name,
            op: ConsumerOp::propose_create(config),
        },
        other => other,
    };
    let describe = matches!(
        operation,
        Command::Create { .. }
            | Command::Info { .. }
            | Command::Consumer {
                op: ConsumerOp::Create { .. } | ConsumerOp::CreateDurable { .. } | ConsumerOp::Info,
                ..
            }
    );
    if let Some(stream) = map.scope.as_ref().and_then(|scope| scope.stream.as_ref()) {
        if let Command::Create { name, .. }
        | Command::Get { name, .. }
        | Command::Info { name }
        | Command::Delete { name } = &operation
        {
            if name != stream {
                return Err(json!({"code":404,"err_code":10059,"description":"stream not found"}));
            }
        }
    }
    let proposed_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|since| u64::try_from(since.as_nanos()).ok())
        .ok_or_else(unavailable)?;
    let committed = timeout(
        INGRESS_LIMIT,
        raft.client_write(Apply {
            proposed_ns,
            operation,
        }),
    )
    .await
    .map_err(|_| unavailable())?
    .map_err(|_| unavailable())?;
    let mut result = committed.data.result.ok_or_else(unavailable)??;
    if let (true, Some(scope)) = (describe, &map.scope) {
        result["cluster"] = cluster_view(
            raft,
            map,
            scope,
            committed.log_id,
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            None,
        )
        .await?;
    }
    Ok(result)
}

/// Resolve once using live Raft observations, with no post-submit retry.
/// A stale leader or failed delivery is an unavailable response, never a
/// local follower read/write or fabricated ACK. No client inbox crosses RPC.
pub(super) async fn ingress(raft: &Server, peers: &PeerMap, operation: Command) -> ApplyResult {
    if !peers.forward {
        return commit_here(raft, peers, operation).await;
    }
    // A newly contacted pinned follower may know the leader's term before
    // its first AppendEntries arrives. Give the *local* committed voter set
    // a bounded chance to catch up before resolving metadata reads. This
    // submits no command and never retries an RPC, write or timed-out read.
    if peers.group.starts_with("full-v1:native-v2:")
        && matches!(operation, Command::Info { .. } | Command::Get { .. })
    {
        raft.wait(Some(Duration::from_millis(650)))
            .metrics(
                |m| m.last_applied.is_some()
                    && m.committed_membership_config.voter_ids().eq(peers.members.keys().copied()),
                "initial pinned membership",
            )
            .await
            .map_err(|_| unavailable())?;
    }
    let target = current_leader(raft).ok_or_else(unavailable)?;
    if target == peers.local {
        commit_here(raft, peers, operation).await
    } else {
        peers
            .call(target, Request::Forward(operation), INGRESS_LIMIT)
            .await
            .map_err(|_| unavailable())?
    }
}
fn current_leader(raft: &Server) -> Option<u64> {
    let metrics = raft.metrics();
    let state = metrics.borrow_watched();
    state.current_leader.filter(|id| state.membership_config.voter_ids().any(|v| v == *id))
}

// The receiver only confirms its own term. A leadership change during
// a request must not forward that request a second time, even transiently.
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
fn enrolled_leader(raft: &Server, map: &PeerMap) -> Option<(u64, u64)> {
    let metrics = raft.metrics();
    let state = metrics.borrow_watched();
    enrolled_target(&state, map)
}

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub(super) fn enrolled_target(state: &openraft::RaftMetrics<Kind>, map: &PeerMap) -> Option<(u64, u64)> {
    if !super::durable::checkpoint::supported(&map.group)
        || map.routed.is_none()
        || map.members.len() != 3
        || !map.members.contains_key(&map.local)
        || state.id != map.local
        || state.running_state.is_err()
    {
        return None;
    }
    let id = state.current_leader?;
    let valid_role = match state.state {
        openraft::ServerState::Leader => id == map.local,
        openraft::ServerState::Follower => id != map.local,
        _ => false,
    };
    (valid_role && map.members.contains_key(&id)
        && state.last_applied.is_some()
        && state.membership_config.voter_ids().eq(map.members.keys().copied())
        && state.committed_membership_config.voter_ids().eq(map.members.keys().copied()))
        .then_some((id, state.current_term))
}

// A successful read barrier from a superseded leader or term cannot
// validate a new operation. Apply the same rule on both sides of an RPC.
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub(super) async fn confirm_term(
    expected: (u64, u64),
    observe: impl Fn() -> Option<(u64, u64)>,
    barrier: impl Future<Output = bool>,
) -> bool {
    observe() == Some(expected) && barrier.await && observe() == Some(expected)
}

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
async fn read_index(raft: &Server) -> Option<Id> {
    let read = timeout(
        Duration::from_millis(550),
        raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex),
    )
    .await
    .ok()?
    .ok()?;
    Some(*read.log_id())
}

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
async fn confirm_here(raft: &Server, map: &PeerMap, term: u64) -> bool {
    confirm_term((map.local, term), || enrolled_leader(raft, map), async {
        read_index(raft).await.is_some()
    }).await
}

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub(super) async fn confirm_quorum(raft: &Server, map: &PeerMap) -> bool {
    let Some((target, term)) = enrolled_leader(raft, map) else {
        return false;
    };
    if target == map.local {
        return confirm_here(raft, map, term).await;
    }
    confirm_term((target, term), || enrolled_leader(raft, map), async {
        map.call::<bool>(target, Request::ConfirmQuorum(term), Duration::from_millis(650))
            .await.unwrap_or(false)
    }).await
}

// A catalog miss on a lagging follower cannot authorize ignoring the
// first publish after a Create ACK. Ask the live leader without logging
// an unrelated Core message or forwarding its body for discovery.
#[cfg(feature = "r3-cli")]
pub(super) async fn catalog_lookup(raft: &Server, map: &PeerMap, subject: String) -> Option<bool> {
    let target = current_leader(raft)?;
    if target == map.local {
        catalog_here(raft, map, subject).await.ok()
    } else {
        map.call(target, Request::CatalogSubject(subject), Duration::from_millis(650)).await.ok()
    }
}

#[cfg(feature = "r3-cli")]
async fn catalog_here(raft: &Server, map: &PeerMap, subject: String) -> io::Result<bool> {
    if map.routed.is_none() || map.scope.as_ref().is_none_or(|s| s.stream.is_some())
        || !nats_rust_jetstream::replica::catalog_data_subject(&subject)
        || current_leader(raft) != Some(map.local)
    {
        return Err(err("not serving this catalog"));
    }
    timeout(Duration::from_millis(550), async {
        raft.ensure_linearizable(openraft::ReadPolicy::ReadIndex).await.map_err(err)?;
        raft.with_state_machine(move |sm| Box::pin(async move { sm.catalog_matches(&subject).await })).await.map_err(err)
    }).await.map_err(err)?
}

async fn handle(raft: &Server, map: &PeerMap, source: u64, req: Request) -> Result<Value, String> {
    match req {
        #[cfg(feature = "native")]
        Request::PrepareTransfer { leader, term } => {
            val(leader == source && handoff::prepare(raft, map, source, term).await)
        }
        #[cfg(feature = "native")]
        Request::TransferLeader(req) => handoff::receive(raft, map, source, req).await,
        #[cfg(feature = "native")]
        Request::HandoffReady(log) => val(handoff::ready(raft, map, source, log).await),
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        Request::ConfirmQuorum(term) => {
            val(map.members.contains_key(&source) && confirm_here(raft, map, term).await)
        }
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        Request::ReadInfo(term, query) => {
            if source == map.local || !map.members.contains_key(&source) {
                return Err("not a remote catalog voter".into());
            }
            val(query.here(raft, map, term).await)
        }
        #[cfg(feature = "r3-cli")]
        Request::CatalogSubject(subject) => {
            let eligible = {
                let metrics = raft.metrics();
                let view = metrics.borrow_watched();
                let member = view.membership_config.voter_ids().any(|v| v == source);
                member
            };
            if !eligible { return Err("not a catalog voter".into()); }
            val(catalog_here(raft, map, subject).await.map_err(|e| e.to_string())?)
        }
        Request::Applied(log) => {
            let ready = raft
                .wait(Some(Duration::from_millis(320)))
                .applied_index(Some(log.index()), "stream metadata barrier")
                .await;
            val(ready.is_ok_and(|m| {
                m.current_leader == Some(source)
                    && m.current_term == log.committed_leader_id().term
                    && m.membership_config.voter_ids().any(|id| id == source)
                    && m.last_applied.is_some_and(|l| {
                        l.index() >= log.index()
                            && l.committed_leader_id() == log.committed_leader_id()
                    })
            }))
        }
        Request::Forward(operation) => {
            let admitted = {
                let metrics = raft.metrics();
                let state = metrics.borrow_watched();
                map.forward
                    && state.current_leader == Some(map.local)
                    && state.membership_config.voter_ids().any(|v| v == source)
            };
            if !admitted {
                return val(Err::<Value, Value>(unavailable()));
            }
            // Never call ingress() from here: at most one forwarding hop.
            // client_write rechecks leadership inside the Raft core.
            val(commit_here(raft, map, operation).await)
        }
        Request::Append(p) => {
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            let heartbeat = p.entries.is_empty().then_some(p.vote.leader_id.term);
            let reply = AppendWire::from(raft.append_entries(p).await.map_err(|e| e.to_string())?);
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            let reply = metadata::attach(raft, map, source, heartbeat, reply);
            val(reply)
        }
        Request::Vote(p) => val(raft.vote(p).await.map_err(|e| e.to_string())?),
        Request::PreVote(p) => val(raft.pre_vote(p).await.map_err(|e| e.to_string())?),
        #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
        Request::SnapshotPart(_) => Err("snapshot requires the authenticated route generation".into()),
        Request::Install(..) if map.group.starts_with("full-v1:") => Err("no snapshot install in full-log mode".into()),
        Request::Install(v, meta, snapshot) => val(raft
            .install_full_snapshot(v, Snapshot { meta, snapshot })
            .await
            .map_err(|e| e.to_string())?),
    }
}

#[cfg(any(test, feature = "lab-rpc"))]
pub(super) async fn listen(sock: TcpListener, map: PeerMap, raft: Server) {
    let slots = Arc::new(Semaphore::new(32));
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            incoming=sock.accept() => {
                let Ok((mut stream,addr))=incoming else {break;};
                if !addr.ip().is_loopback(){continue;}
                let Ok(permit)=slots.clone().try_acquire_owned() else {continue;};
                let map=map.clone();
                let raft=raft.clone();
                tasks.spawn(async move {
                    let _permit=permit;
                    let _=timeout(Duration::from_secs(3),async {
                        // One fresh challenge per connection, covered by the
                        // signed request and response. No reused request ID.
                        let challenge = rand::random();
                        stream.write_u128(challenge).await?;
                        let request:Frame<Request>=recv(&mut stream,&map).await?;
                        if request.correlation != challenge {
                            return Err(err("peer request not bound to this connection"));
                        }
                        let result=handle(&raft,&map,request.from,request.body).await;
                        send(&mut stream,map.frame(request.from,request.correlation,result),&map).await
                    }).await;
                });
            }
        }
    }
}
