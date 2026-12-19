// SPDX-License-Identifier: Apache-2.0
//! An optional applied position in the same authenticated heartbeat reply.
//! Never use it to establish leadership, grant a read, or complete a handoff.
use super::super::{AppendWire, Matched};
use super::{identify, position, Id, Leader, PeerMap, Server};
use nats_rust_routes::ControlPeer;
use openraft::async_runtime::watch::WatchReceiver;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Mutex};

pub(in super::super) fn attach(
    raft: &Server,
    map: &PeerMap,
    source: u64,
    heartbeat: Option<u64>,
    mut reply: AppendWire,
) -> AppendWire {
    if let (Some(term), AppendWire::Accepted(Some(ack))) = (heartbeat, &mut reply) {
        let rx = raft.metrics();
        let m = rx.borrow_watched();
        ack.applied = observed(&m, map, Leader { id: source, term }, ack.matched);
    }
    reply
}

pub(super) fn observed(
    m: &openraft::RaftMetrics<super::super::Kind>,
    map: &PeerMap,
    leader: Leader,
    matched: Id,
) -> Option<Id> {
    let applied = m.last_applied?;
    let at = position(applied);
    (leader.id != map.local
        && leader.current(identify(m, map))
        && at.term == leader.term
        && at.reached(position(matched))
        && at.reached(position(m.local_committed?)))
    .then_some(applied)
}

pub(super) fn decode(term: u64, reply: &Value) -> Option<Id> {
    let AppendWire::Accepted(Some(Matched {
        matched,
        applied: Some(log),
    })) = serde_json::from_value(reply.clone()).ok()?
    else {
        return None;
    };
    (position(log).term == term && position(log).reached(position(matched))).then_some(log)
}

// Keep at most one sample per pinned peer. A later INFO always starts after
// every request already sent, even if that request's response is still in flight.
#[derive(Default)]
pub(in super::super) struct Reports(Mutex<BTreeMap<String, (ControlPeer, u64, Id)>>);

impl Reports {
    pub(in super::super) fn record(&self, peer: ControlPeer, id: u64, term: u64, reply: &Value) {
        let Some(log) = decode(term, reply) else {
            return;
        };
        let mut reports = self.0.lock().unwrap();
        if reports.get(peer.server_id()).is_none_or(|old| old.1 < id) {
            reports.insert(peer.server_id().to_owned(), (peer, id, log));
        }
    }
}

pub(in super::super) fn reported(map: &PeerMap, voter: u64, start: u64, through: Id) -> bool {
    let (Some(bus), Some(key)) = (&map.routed, map.trusted.get(&voter)) else {
        return false;
    };
    let stamp = bus
        .progress
        .0
        .lock()
        .unwrap()
        .get(&key.public_key())
        .cloned();
    stamp.is_some_and(|(peer, sent, applied)| {
        position(through).reported_by(position(applied), start, sent, bus.current(&peer))
    })
}
