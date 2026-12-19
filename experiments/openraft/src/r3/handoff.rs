// SPDX-License-Identifier: Apache-2.0
//! One best-effort leadership transfer, entirely on the authenticated routes.
//! No replay of a client operation. The CLI owns the overall stop deadline.
#[path = "handoff/admission.rs"]
mod admission;
#[path = "handoff/decision.rs"]
mod decision;
#[cfg(test)]
#[path = "handoff/tests.rs"]
mod tests;

use super::{val, Id, Kind, PeerMap, Request, Server};
pub(super) use admission::Admission;
pub(in super::super) use admission::Permit;
use decision::{Plan, Stamp};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::raft::TransferLeaderRequest;
use openraft::{RaftMetrics, ReadPolicy, ServerState};
use serde_json::Value;
use std::time::Duration;

const PEER_WAIT: Duration = Duration::from_millis(550);

fn roster(m: &RaftMetrics<Kind>, map: &PeerMap) -> bool {
    map.routed.is_some()
        && map.forward
        && map
            .scope
            .as_ref()
            .is_some_and(|s| s.stream.is_none() && s.names.keys().eq(map.members.keys()))
        && map.members.len() == 3
        && map.members.contains_key(&map.local)
        && map.members.keys().eq(map.trusted.keys())
        && m.id == map.local
        && m.running_state.is_ok()
        && m.membership_config
            .voter_ids()
            .eq(map.members.keys().copied())
        && m.committed_membership_config
            .voter_ids()
            .eq(map.members.keys().copied())
}

fn view(m: &RaftMetrics<Kind>, map: &PeerMap) -> Option<Stamp> {
    let leader = m.current_leader?;
    let log = m.last_applied?;
    let role = if leader == map.local {
        ServerState::Leader
    } else {
        ServerState::Follower
    };
    (roster(m, map)
        && m.state == role
        && map.members.contains_key(&leader)
        && m.vote.is_committed()
        && m.vote.leader_id.voted_for == leader
        && m.vote.leader_id.term == m.current_term
        && log.committed_leader_id().term == m.current_term
        && m.local_committed.is_some_and(|c| {
            c.committed_leader_id() == log.committed_leader_id() && c.index() >= log.index()
        }))
    .then_some(Stamp {
        leader,
        term: m.current_term,
        index: log.index(),
    })
}

fn current(raft: &Server, map: &PeerMap) -> Option<Stamp> {
    let rx = raft.metrics();
    let m = rx.borrow_watched();
    view(&m, map)
}

// Wait for the *local* committed new term before the first quorum check.
// No application command has been routed, proposed or retried at this point.
pub(in super::super) async fn admit<'a>(
    raft: &Server,
    map: &'a PeerMap,
) -> Result<Option<Permit<'a>>, ()> {
    let Some(bus) = &map.routed else {
        return Ok(None);
    };
    bus.admission
        .enter(|term| async move {
            raft.wait(None)
                .metrics(
                    |m| decision::resume_after(term, view(m, map)),
                    "handoff applied a newer term",
                )
                .await
                .is_ok()
        })
        .await
        .map(Some)
}

pub(super) async fn prepare(raft: &Server, map: &PeerMap, from: u64, term: u64) -> bool {
    let Some(bus) = &map.routed else { return false };
    let same = || {
        from != map.local && current(raft, map).is_some_and(|v| v.leader == from && v.term == term)
    };
    same()
        && tokio::time::timeout(
            PEER_WAIT,
            bus.admission.prepare(term, Duration::from_secs(3), same),
        )
        .await
        .unwrap_or(false)
}

fn source(raft: &Server, map: &PeerMap) -> Option<(Stamp, Id)> {
    let rx = raft.metrics();
    let m = rx.borrow_watched();
    let v = view(&m, map)?;
    if v.leader != map.local || m.last_log_index != Some(v.index) {
        return None;
    }
    Some((v, m.last_applied?))
}

async fn applied(map: &PeerMap, peer: u64, log: Id) -> bool {
    map.call::<bool>(peer, Request::Applied(log), PEER_WAIT)
        .await
        .unwrap_or(false)
}

// OpenRaft broadcasts this to *both* followers to release the old lease.
// Only the designated successor can campaign. OpenRaft checks the flushed
// log at the target and the vote again in RaftCore before handling it.
fn accepts(
    m: &RaftMetrics<Kind>,
    map: &PeerMap,
    from: u64,
    req: &TransferLeaderRequest<Kind>,
) -> bool {
    let to = *req.to_node_id();
    view(m, map).is_some_and(|v| {
        v.leader == from
            && from != map.local
            && to != from
            && map.members.contains_key(&to)
            && m.vote == *req.from_leader()
            && req.last_log_id().is_some_and(|log| {
                log.committed_leader_id().term == v.term && log.index() >= v.index
            })
    })
}

pub(super) async fn receive(
    raft: &Server,
    map: &PeerMap,
    from: u64,
    req: TransferLeaderRequest<Kind>,
) -> Result<Value, String> {
    let bus = map.routed.as_ref().ok_or("missing route bus")?;
    if !bus.admission.armed(req.from_leader().leader_id.term).await {
        return Err("transfer not prepared in this term".into());
    }
    {
        let rx = raft.metrics();
        let m = rx.borrow_watched();
        if !accepts(&m, map, from, &req) {
            return Err("not the current routed leader and roster".into());
        }
    }
    val(raft
        .handle_transfer_leader(req)
        .await
        .map_err(|e| e.to_string())?)
}

// A majority that includes the outgoing member alone is insufficient.
// Check ReadIndex at the new leader AND application of its new-term entry
// at the other survivor, without adding a client command to the log.
pub(super) async fn ready(raft: &Server, map: &PeerMap, from: u64, log: Id) -> bool {
    let Some(&other) = map.members.keys().find(|&&n| n != from && n != map.local) else {
        return false;
    };
    let same_leader = || {
        current(raft, map).is_some_and(|m| {
            m.leader == map.local
                && m.term == log.committed_leader_id().term
                && m.index >= log.index()
        })
    };
    if from == map.local || !map.members.contains_key(&from) || !same_leader() {
        return false;
    }
    let (read, survivor) = tokio::join!(
        tokio::time::timeout(PEER_WAIT, raft.ensure_linearizable(ReadPolicy::ReadIndex)),
        applied(map, other, log)
    );
    decision::survivors_ready(matches!(read, Ok(Ok(_))), survivor, same_leader())
}

pub(in super::super) async fn transfer(
    raft: &Server,
    map: &PeerMap,
) -> Result<Option<String>, &'static str> {
    let initial = {
        let rx = raft.metrics();
        let m = rx.borrow_watched();
        if m.state != ServerState::Leader || m.current_leader != Some(map.local) {
            return Ok(None);
        }
        view(&m, map).ok_or("leader has no current committed entry or roster")?
    };
    let bus = map.routed.as_ref().ok_or("missing route bus")?;
    let _drained = bus.admission.drain().await;
    let mut peers = map.members.keys().copied().filter(|id| *id != map.local);
    let a = peers.next().ok_or("missing first peer")?;
    let b = peers.next().ok_or("missing second peer")?;
    let pause = |peer| async move {
        let req = Request::PrepareTransfer {
            leader: map.local,
            term: initial.term,
        };
        map.call::<bool>(peer, req, PEER_WAIT)
            .await
            .unwrap_or(false)
    };
    if tokio::join!(pause(a), pause(b)) != (true, true) {
        return Err("could not drain both survivors");
    }
    // The last in-flight write may have advanced our log while draining.
    let (old, log) = source(raft, map)
        .filter(|(v, _)| v.term == initial.term && v.index >= initial.index)
        .ok_or("departing leader changed during drain")?;
    let (first, second) = tokio::join!(applied(map, a, log), applied(map, b, log));
    let plan = Plan::select(
        map.local,
        old,
        [a, b],
        [first, second],
        source(raft, map).map(|v| v.0),
    )
    .ok_or("both survivors must be current in the same term")?;

    // Successful submission only queues the request. Never submit it twice.
    raft.trigger()
        .transfer_leader(plan.target)
        .await
        .map_err(|_| "transfer queue closed")?;
    let seen = raft
        .wait(Some(Duration::from_millis(1750)))
        .metrics(
            |m| view(m, map).is_some_and(|v| plan.elected(v)),
            "successor committed a new term",
        )
        .await
        .map_err(|_| "successor was not observed")?;
    let elected = view(&seen, map).ok_or("successor observation changed")?;
    let entry = seen.last_applied.ok_or("missing successor log")?;
    let confirmed = map
        .call::<bool>(
            plan.target,
            Request::HandoffReady(entry),
            Duration::from_millis(700),
        )
        .await
        .unwrap_or(false);
    if !plan.confirmed(elected, confirmed, current(raft, map)) {
        return Err("new majority was not confirmed");
    }
    let names = &map.scope.as_ref().ok_or("missing roster names")?.names;
    let from = names.get(&map.local).ok_or("missing local name")?;
    let to = names.get(&plan.target).ok_or("missing successor name")?;
    Ok(Some(format!(
        "source={from} target={to} previous_term={} term={} previous_index={} applied={}",
        old.term, elected.term, old.index, elected.index
    )))
}
