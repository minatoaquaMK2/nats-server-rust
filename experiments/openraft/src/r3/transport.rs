// SPDX-License-Identifier: Apache-2.0
//! Signed loopback transport for Raft RPCs and opt-in one-hop ingress.
//! Fixed, ephemeral voter identities. No external listeners.
use super::Server;
use nats_openraft_apply::{Id, Kind, Meta, Request as Apply, Snapshot};
use nats_rust_jetstream::replica::Command;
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
use std::{collections::BTreeMap, future::Future, io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
    time::timeout,
};

const MAX_FRAME: usize = 3 * 1024 * 1024;
const PROTOCOL: &str = "openraft-local/3";
const INGRESS_LIMIT: Duration = Duration::from_secs(3);
#[derive(Clone)]
pub(super) struct Scope {
    pub cluster: String,
    pub stream: String,
    pub names: BTreeMap<u64, String>,
}
#[derive(Clone)]
pub(super) struct PeerMap {
    pub local: u64,
    pub forward: bool,
    pub scope: Option<Arc<Scope>>,
    pub group: String,
    pub own: Arc<KeyPair>,
    pub trusted: Arc<BTreeMap<u64, KeyPair>>,
    pub members: Arc<BTreeMap<u64, BasicNode>>,
}

fn err(reason: impl ToString) -> io::Error {
    io::Error::other(reason.to_string())
}
fn parse_addr(addr: &str) -> io::Result<SocketAddr> {
    let ip: SocketAddr = addr.parse().map_err(err)?;
    if !ip.ip().is_loopback() || ip.port() == 0 {
        return Err(err("peer endpoint must remain local"));
    }
    Ok(ip)
}

#[derive(Serialize, Deserialize)]
struct Frame<T> {
    version: String,
    group: String,
    from: u64,
    to: u64,
    correlation: u128,
    body: T,
}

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
    Install(Vote, Meta, Vec<u8>),
    Forward(Command),
    Applied(Id),
}
#[derive(Serialize, Deserialize)]
enum AppendWire {
    Accepted(Option<Id>),
    Conflict(Id, Option<Vec<Id>>),
    HigherVote(Vote),
}
impl From<AppendResult<Kind>> for AppendWire {
    fn from(r: AppendResult<Kind>) -> Self {
        match r {
            Ok(id) => Self::Accepted(id),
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
            AppendWire::Accepted(id) => Ok(id),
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
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snap: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        o: RPCOption,
    ) -> Result<SnapshotResponse<Kind>, StreamingError<Kind>> {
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

// Only the voter that just committed the operation supplies cluster metadata.
// A heartbeat alone is not evidence that a follower applied this stream view.
async fn cluster_view(
    raft: &Server,
    peers: &PeerMap,
    scope: &Scope,
    log: Id,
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
    let describe = matches!(operation, Command::Create { .. } | Command::Info { .. });
    if let Some(scope) = &map.scope {
        if let Command::Create { name, .. } | Command::Get { name, .. } | Command::Info { name } =
            &operation
        {
            if *name != scope.stream {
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
        result["cluster"] = cluster_view(raft, map, scope, committed.log_id).await?;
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
    let target = {
        let metrics = raft.metrics();
        let state = metrics.borrow_watched();
        state
            .current_leader
            .filter(|id| state.membership_config.voter_ids().any(|v| v == *id))
    }
    .ok_or_else(unavailable)?;
    if target == peers.local {
        commit_here(raft, peers, operation).await
    } else {
        peers
            .call(target, Request::Forward(operation), INGRESS_LIMIT)
            .await
            .map_err(|_| unavailable())?
    }
}
async fn handle(raft: &Server, map: &PeerMap, source: u64, req: Request) -> Result<Value, String> {
    match req {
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
        Request::Append(p) => val(AppendWire::from(
            raft.append_entries(p).await.map_err(|e| e.to_string())?,
        )),
        Request::Vote(p) => val(raft.vote(p).await.map_err(|e| e.to_string())?),
        Request::PreVote(p) => val(raft.pre_vote(p).await.map_err(|e| e.to_string())?),
        Request::Install(..) if map.group.starts_with("full-v1:") => Err("no snapshot install in full-log mode".into()),
        Request::Install(v, meta, snapshot) => val(raft
            .install_full_snapshot(v, Snapshot { meta, snapshot })
            .await
            .map_err(|e| e.to_string())?),
    }
}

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
