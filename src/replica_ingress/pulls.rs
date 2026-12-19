// SPDX-License-Identifier: Apache-2.0
//! Bounded, broker-local interest for batch-one pulls. Only a committed
//! empty result permits parking. No inbox, timer or waiter enters Raft.
use super::*;
use std::{collections::VecDeque, time::Duration};
use tokio::time::{sleep_until, Instant};

const EXPIRED: &str = "408 Request Timeout\r\nNats-Pending-Messages: 1\r\nNats-Pending-Bytes: 0";
const MAX_WAITING: usize = 512;
pub(super) const MAX_EXPIRES_NS: u64 = 30_000_000_000;

pub(super) struct Wait {
    expires: Instant,
    wake: Instant,
    changes: KnownSubjects,
}

impl Wait {
    pub(super) fn new(known: &KnownSubjects, expires_ns: u64) -> Self {
        let expires = Instant::now() + Duration::from_nanos(expires_ns);
        Self {
            expires,
            wake: expires,
            changes: known.clone(),
        }
    }
}

fn interested(item: &Item, b: &Broker) -> bool {
    item.target.as_ref().is_some_and(|(id, session, inbox)| {
        b.clients.get(id).is_some_and(|c| {
            c.connected
                && c.identity.account == DEFAULT_ACCOUNT
                && Arc::ptr_eq(&c.stop, session)
                && c.subs.values().any(|s| subject::matches(&s.pattern, inbox))
        })
    })
}

#[derive(Default)]
pub(super) struct Waiters(VecDeque<(Item, Wait)>);

impl Waiters {
    // All requests in this worker share one applied-catalog watch, but
    // each tracks its own last-seen version. A publish concurrent with an
    // empty reply must not be missed between that reply and parking.
    pub(super) async fn next(&mut self, rx: &mut mpsc::Receiver<Item>) -> Option<Item> {
        while let Some((_, first)) = self.0.front() {
            let now = Instant::now();
            if let Some(i) = self
                .0
                .iter()
                .position(|(_, w)| w.wake <= now || !matches!(w.changes.has_changed(), Ok(false)))
            {
                let (mut item, wait) = self.0.remove(i).unwrap();
                item.wait = Some(wait);
                return Some(item);
            }
            let mut watch = first.changes.clone();
            let wake = self.0.iter().map(|(_, w)| w.wake).min().unwrap();
            tokio::select! {
                item = rx.recv() => return item,
                _ = watch.changed() => {},
                _ = sleep_until(wake) => {},
            }
        }
        rx.recv().await
    }

    // Dropped connections and subscriptions cannot claim a later message.
    // A timed out operation already submitted to Raft may have committed.
    // No such operation is retried here.
    pub(super) fn admit(&mut self, item: &mut Item, state: &Shared) -> bool {
        let mut b = state.lock().unwrap();
        self.0.retain(|(item, _)| interested(item, &b));
        if !interested(item, &b) {
            return false;
        }
        let Some(wait) = item.wait.as_mut() else {
            return true;
        };
        let status = if wait.expires <= Instant::now() {
            EXPIRED
        } else if self.0.len() >= MAX_WAITING {
            "409 Exceeded MaxWaiting"
        } else if wait.changes.has_changed().is_err() {
            "503 Service Unavailable"
        } else {
            wait.changes.borrow_and_update();
            return true;
        };
        let (id, _, inbox) = item.target.as_ref().unwrap();
        consumer::Frame::Status(inbox.clone(), status).deliver(&mut b, *id);
        false
    }

    pub(super) fn park(&mut self, mut item: Item, empty: &Value, created: u64) {
        if let Command::Consumer { op, .. } = &mut item.command {
            *op = nats_rust_jetstream::replica::ConsumerOp::ResumePull { created };
        }
        let mut wait = item.wait.take().unwrap();
        wait.wake = wait.expires;
        if let Some(ns) = empty["retry_ns"]
            .as_u64()
            .filter(|n| *n > 0 && *n <= MAX_EXPIRES_NS)
        {
            wait.wake = wait.wake.min(Instant::now() + Duration::from_nanos(ns));
        }
        self.0.push_back((item, wait));
    }

    // Interest is ephemeral and local to this front end. It cannot be
    // reconstructed from the durable cursor after a disconnect or restart.
    pub(super) fn count(&mut self, state: &Shared, info: &Value) -> usize {
        if !self.0.is_empty() {
            let b = state.lock().unwrap();
            self.0.retain(|(item, _)| interested(item, &b));
        }
        self.0
            .iter()
            .filter(|(item, _)| item.command.waits_on(info))
            .count()
    }
}
