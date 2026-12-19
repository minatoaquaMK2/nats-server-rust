// SPDX-License-Identifier: Apache-2.0
//! Drain local SDK submissions before the old leader relinquishes its lease.
//! Only admission takes a read guard. In particular, an already admitted
//! forward and its quorum RPCs must be able to finish during a remote drain.
use std::{future::Future, time::Duration};
use tokio::{
    sync::{RwLock, RwLockReadGuard, RwLockWriteGuard},
    time::{timeout_at, Instant},
};

#[derive(Default)]
pub struct Admission(RwLock<Option<Pause>>);

pub struct Pause {
    term: u64,
    until: Instant,
}

pub type Permit<'a> = RwLockReadGuard<'a, Option<Pause>>;

impl Admission {
    pub async fn drain(&self) -> RwLockWriteGuard<'_, Option<Pause>> {
        self.0.write().await
    }

    pub async fn armed(&self, term: u64) -> bool {
        self.0
            .read()
            .await
            .as_ref()
            .is_some_and(|p| p.term == term && Instant::now() < p.until)
    }

    pub async fn prepare(
        &self,
        term: u64,
        ttl: Duration,
        still_current: impl FnOnce() -> bool,
    ) -> bool {
        let mut slot = self.drain().await;
        if !still_current() || slot.as_ref().is_some_and(|p| p.term >= term) {
            return false;
        }
        *slot = Some(Pause {
            term,
            until: Instant::now() + ttl,
        });
        true
    }

    /// No background task owns a peer, route or disk. A caller caught in
    /// the pause fails on expiry. Later arrivals take the normal live path.
    pub async fn enter<F: Future<Output = bool>>(
        &self,
        new_term: impl FnOnce(u64) -> F,
    ) -> Result<Permit<'_>, ()> {
        let permit = self.0.read().await;
        if let Some(p) = permit.as_ref().filter(|p| Instant::now() < p.until) {
            if !matches!(timeout_at(p.until, new_term(p.term)).await, Ok(true)) {
                return Err(());
            }
        }
        Ok(permit)
    }
}
