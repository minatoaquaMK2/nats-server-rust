//! Account-scoped, bounded cache of *candidate* subscriptions. The broker
//! invalidates before changing ownership; echo, permissions, queue selection
//! and remaining-delivery limits are never cached. All operations run under
//! the same broker lock as subscription changes.
use crate::{broker::Client, subject};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

const MAX_ENTRIES: usize = 1024;
const MAX_CHARGE: usize = 1024 * 1024;

type Binding = (u64, String);
type Targets = Arc<[Binding]>;

struct Entry {
    bindings: Targets,
    fanout: usize,
}
#[derive(Default)]
struct Partition {
    entries: HashMap<String, Entry>,
    charge: usize,
    inserts: u64,
    removes: u64,
    matches: u64,
    hits: u64,
}
#[derive(Default)]
pub(crate) struct Interest {
    by_account: HashMap<String, Partition>,
    entries: usize,
    charge: usize,
}
impl Interest {
    fn partition(&mut self, account: &str) -> &mut Partition {
        if !self.by_account.contains_key(account) {
            self.by_account
                .insert(account.to_owned(), Partition::default());
        }
        self.by_account.get_mut(account).unwrap()
    }

    pub fn clear(&mut self) {
        for p in self.by_account.values_mut() {
            p.entries = HashMap::new();
            p.charge = 0;
        }
        self.charge = 0;
        self.entries = 0;
    }

    fn invalidate(&mut self, account: &str) {
        if let Some(p) = self.by_account.get_mut(account) {
            self.charge -= p.charge;
            self.entries -= p.entries.len();
            p.entries = HashMap::new();
            p.charge = 0;
        }
    }

    pub fn inserted(&mut self, account: &str) {
        self.invalidate(account);
        let p = self.partition(account);
        p.inserts = p.inserts.saturating_add(1);
    }

    pub fn removed(&mut self, account: &str, count: usize) {
        if count == 0 {
            return;
        }
        self.invalidate(account);
        let p = self.partition(account);
        p.removes = p.removes.saturating_add(count as u64);
    }

    pub fn lookup(
        &mut self,
        account: &str,
        literal: &str,
        clients: &BTreeMap<u64, Client>,
        disabled: bool,
    ) -> Targets {
        let p = self.partition(account);
        p.matches = p.matches.saturating_add(1);
        if !disabled {
            if let Some(entry) = p.entries.get(literal) {
                p.hits = p.hits.saturating_add(1);
                return Arc::clone(&entry.bindings);
            }
        }
        let mut targets = Vec::new();
        let mut ordinary = 0;
        let mut queues = HashSet::new();
        // Bound both number of entries and charged data (not allocator RSS).
        let mut charge = literal
            .len()
            .saturating_add(size_of::<Entry>() + size_of::<String>());
        for (&cid, client) in clients {
            if client.identity.account != account {
                continue;
            }
            for (sid, sub) in &client.subs {
                if !subject::matches(&sub.pattern, literal) {
                    continue;
                }
                if let Some(q) = &sub.queue {
                    queues.insert(q);
                } else {
                    ordinary += 1;
                }
                targets.push((cid, sid.clone()));
                charge = charge.saturating_add(size_of::<Binding>() + sid.len());
            }
        }
        let bindings: Targets = targets.into();
        if !disabled && charge <= MAX_CHARGE {
            if self.entries >= MAX_ENTRIES || self.charge.saturating_add(charge) > MAX_CHARGE {
                self.clear();
            }
            self.entries += 1;
            self.charge += charge;
            let p = self.partition(account);
            p.charge += charge;
            p.entries.insert(
                literal.to_owned(),
                Entry {
                    bindings: Arc::clone(&bindings),
                    fanout: ordinary + queues.len(),
                },
            );
        }
        bindings
    }

    pub fn stats(&self, account: &str, subscriptions: usize) -> Value {
        let mut inserts = 0u64;
        let mut removes = 0u64;
        let mut matches = 0u64;
        let mut hits = 0u64;
        let mut cached = 0;
        let mut max_fanout = 0;
        let mut total = 0;
        for (name, p) in &self.by_account {
            if !account.is_empty() && name != account {
                continue;
            }
            inserts = inserts.saturating_add(p.inserts);
            removes = removes.saturating_add(p.removes);
            matches = matches.saturating_add(p.matches);
            hits = hits.saturating_add(p.hits);
            cached += p.entries.len();
            for e in p.entries.values() {
                max_fanout = max_fanout.max(e.fanout);
                total += e.fanout;
            }
        }
        json!({"num_subscriptions":subscriptions,"num_cache":cached,
            "num_inserts":inserts,"num_removes":removes,"num_matches":matches,
            "cache_hit_rate":hits as f64/matches.max(1) as f64,"max_fanout":max_fanout,
            "avg_fanout":total as f64/cached.max(1) as f64})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{auth::Principal, broker::Subscription};

    fn client(name: &str) -> Client {
        let (tx, _) = tokio::sync::mpsc::unbounded_channel();
        let addr = "127.0.0.1:4222".parse().unwrap();
        let mut c = Client::new(addr, addr, tx, 1024, false, false);
        let mut p = Principal::default();
        p.account = name.into();
        c.identity = Arc::new(p);
        c
    }
    #[test]
    fn misses_hits_invalidation_account_boundaries_and_group_fanout() {
        let mut index = Interest::default();
        let mut clients = BTreeMap::from([(1, client("A")), (2, client("B"))]);
        assert!(index.lookup("A", "orders.eu", &clients, false).is_empty());
        assert!(index.lookup("B", "orders.eu", &clients, false).is_empty());
        for (id, queue) in [("1", None), ("2", Some("workers")), ("3", Some("workers"))] {
            clients.get_mut(&1).unwrap().subs.insert(
                id.into(),
                Subscription {
                    pattern: "orders.*".into(),
                    queue: queue.map(str::to_owned),
                    delivered: 0,
                    max: 0,
                },
            );
            index.inserted("A");
        }
        assert_eq!(index.stats("A", 3)["num_cache"], 0);
        assert_eq!(index.lookup("A", "orders.eu", &clients, false).len(), 3);
        assert_eq!(index.lookup("A", "orders.eu", &clients, false).len(), 3);
        assert!(index.lookup("B", "orders.eu", &clients, false).is_empty());
        let stats = index.stats("A", 3);
        assert_eq!(stats["max_fanout"], 2);
        assert_eq!(stats["avg_fanout"], 2.0);
        assert_eq!(stats["num_inserts"], 3);
        assert_eq!(stats["num_matches"], 3);
        assert_eq!(stats["cache_hit_rate"], 1. / 3.);
        assert_eq!(index.stats("B", 0)["cache_hit_rate"], 0.5);
        index.removed("A", 3);
        clients.remove(&1);
        assert!(index.lookup("A", "orders.eu", &clients, false).is_empty());
        assert_eq!(index.stats("A", 0)["num_removes"], 3);
        assert_eq!(index.stats("", 0)["num_cache"], 2);
        index.clear();
        assert_eq!(index.stats("", 0)["num_cache"], 0);
    }
    #[test]
    fn global_bounds_and_disabled_cache() {
        let mut index = Interest::default();
        let c = BTreeMap::new();
        for i in 0..(3 * MAX_ENTRIES) {
            let key = format!("events.{}.{i}", "x".repeat(688));
            index.lookup(if i % 2 == 0 { "A" } else { "B" }, &key, &c, false);
            assert!(index.entries <= MAX_ENTRIES && index.charge <= MAX_CHARGE);
        }
        index.clear();
        index.lookup("A", &"x".repeat(MAX_CHARGE), &c, false);
        index.lookup("A", "test", &c, true);
        index.lookup("A", "test", &c, true);
        assert_eq!(index.entries, 0);
        assert_eq!(index.stats("A", 0)["cache_hit_rate"], 0.0);
    }
}
