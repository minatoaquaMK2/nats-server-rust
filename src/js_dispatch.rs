//! Broker-local dispatch and ownership of the standard single-node JetStream engines.
use crate::{broker::Client, config::Config, proto::Publication, subject};
use nats_rust_jetstream::{Engine, Message, Outcome};
use serde_json::Value;
use std::{collections::BTreeMap, io, time::Duration};

#[derive(Default)]
pub(crate) struct JetStream {
    engines: BTreeMap<String, Engine>,
    // Drop only after the last local engine has released its own files.
    root_owner: Option<std::fs::File>,
}

impl JetStream {
    pub(crate) fn open(cfg: &Config, name: &str) -> io::Result<Self> {
        let mut engines = BTreeMap::new();
        #[cfg(target_os = "linux")]
        if let Some(mode) = &cfg.bound_store {
            // All explicit openers own the root lease. No fallback to an ordinary store.
            use crate::config::BoundStore;
            let mut engine = match mode {
                BoundStore::Handoff(id) => nats_rust_jetstream::handoff::open(&cfg.store_dir, *id)?,
                BoundStore::CreateGo => Engine::create_go_file_store(&cfg.store_dir)?,
                BoundStore::Takeover(spec) => Engine::take_over_go_store(&cfg.store_dir, spec)?,
            };
            engine.set_server_name(name);
            engine.set_direct_pending_budget(cfg.max_pending);
            engines.insert(crate::auth::DEFAULT_ACCOUNT.into(), engine);
            return Ok(Self {
                engines,
                root_owner: None,
            });
        }
        let root_owner = if cfg.jetstream {
            crate::storage_guard::open_standalone(&cfg.store_dir)?
        } else {
            None
        };
        for (account, conf) in &cfg.accounts {
            if conf.jetstream {
                let mut engine = Engine::open(cfg.store_dir.join("jetstream-rust").join(account))?;
                engine.set_server_name(name);
                engine.set_direct_pending_budget(cfg.max_pending);
                engines.insert(account.clone(), engine);
            }
        }
        Ok(Self {
            engines,
            root_owner,
        })
    }

    pub(crate) fn has_accounts(&self) -> bool {
        !self.engines.is_empty()
    }

    pub(crate) fn enabled_for(&self, account: &str) -> bool {
        self.engines.contains_key(account)
    }

    pub(crate) fn has_storage_error(&self) -> bool {
        self.engines.values().any(|e| e.storage_error().is_some())
    }

    pub(crate) fn account_names(&self) -> impl Iterator<Item = &String> {
        self.engines.keys()
    }

    pub(crate) fn account_stats(
        &self,
        account: &str,
        streams: bool,
        consumers: bool,
        config: bool,
    ) -> Option<Value> {
        self.engines
            .get(account)
            .map(|engine| engine.stats_with_config(streams, consumers, config))
    }

    pub(crate) fn close(&mut self) {
        self.engines.clear();
        self.root_owner = None;
    }

    pub(crate) fn disconnect(&mut self, account: &str, id: u64) {
        if let Some(engine) = self.engines.get_mut(account) {
            engine.transfer_disconnect(id);
        }
    }

    pub(crate) fn set_pending_budget(&mut self, max_pending: usize) {
        for engine in self.engines.values_mut() {
            engine.set_direct_pending_budget(max_pending);
        }
    }

    pub(crate) fn replay_wait(&self) -> Option<Duration> {
        self.engines.values().filter_map(Engine::replay_wait).min()
    }

    pub(crate) fn tick(&mut self, clients: &BTreeMap<u64, Client>) -> Vec<(String, Vec<Message>)> {
        let mut deliveries = Vec::new();
        for (account, engine) in &mut self.engines {
            update_interest(clients, account, engine);
            let messages = engine.tick();
            if !messages.is_empty() {
                deliveries.push((account.clone(), messages));
            }
        }
        deliveries
    }

    // These connection-bound transfer frames do not pass through Core routing.
    // When no engine owns the account the caller preserves the Core fallback.
    pub(crate) fn publish_transfer(
        &mut self,
        account: &str,
        id: u64,
        p: &Publication,
    ) -> Option<Outcome> {
        if !Engine::is_transfer_frame(&p.subject) {
            return None;
        }
        let engine = self.engines.get_mut(account)?;
        Some(engine.publish_from(id, &p.subject, p.reply.as_deref(), &p.headers, &p.payload))
    }

    // Ordinary publications still follow Core and system dispatch first.
    pub(crate) fn publish(
        &mut self,
        clients: &BTreeMap<u64, Client>,
        account: &str,
        id: u64,
        p: &Publication,
        snapshot_receiver: impl FnOnce(&str) -> Option<u64>,
    ) -> Option<(Outcome, bool)> {
        let engine = self.engines.get_mut(account)?;
        let before = engine.replay_deadline();
        update_interest(clients, account, engine);
        let outcome = engine.publish_from_with_snapshot_receiver(
            id,
            &p.subject,
            p.reply.as_deref(),
            &p.headers,
            &p.payload,
            snapshot_receiver,
        );
        Some((outcome, before != engine.replay_deadline()))
    }
}

fn update_interest(clients: &BTreeMap<u64, Client>, account: &str, engine: &mut Engine) {
    fn interested(c: &Client, account: &str, subj: &str) -> bool {
        c.identity.account == account
            && c.subs.values().any(|s| {
                subject::matches(&s.pattern, subj)
                    && !c
                        .identity
                        .permissions
                        .subscribe
                        .denied(subj, s.queue.as_deref())
            })
    }
    engine.update_interest(|s| clients.values().any(|c| interested(c, account, s)));
    engine.refresh_transfer_interest(|owner, s| {
        clients
            .get(&owner)
            .is_some_and(|c| interested(c, account, s))
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{accounts::Account, auth::DEFAULT_ACCOUNT};
    use bytes::Bytes;
    use serde_json::json;

    fn publication(subject: &str, payload: &'static [u8]) -> Publication {
        Publication {
            subject: subject.into(),
            reply: Some("_INBOX.js".into()),
            headers: Bytes::new(),
            payload: Bytes::from_static(payload),
        }
    }

    fn request(js: &mut JetStream, account: &str, p: &Publication) -> Value {
        let (outcome, _) = js
            .publish(&BTreeMap::new(), account, 1, p, |_| {
                panic!("normal JetStream operation cannot bind a snapshot receiver")
            })
            .unwrap();
        assert!(outcome.handled);
        assert_eq!(outcome.messages.len(), 1);
        assert_eq!(outcome.messages[0].subject, "_INBOX.js");
        serde_json::from_slice(&outcome.messages[0].payload).unwrap()
    }

    #[test]
    fn owns_standard_files_and_dispatches_in_account() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.jetstream = true;
        cfg.store_dir = root.path().to_owned();
        cfg.accounts.get_mut(DEFAULT_ACCOUNT).unwrap().jetstream = true;
        cfg.accounts.insert(
            "OTHER".into(),
            Account {
                jetstream: true,
                ..Account::default()
            },
        );
        let mut js = JetStream::open(&cfg, "TEST").unwrap();
        assert!(js.has_accounts());
        assert!(js.enabled_for(DEFAULT_ACCOUNT));
        assert!(!js.enabled_for("$SYS"));
        assert!(JetStream::open(&cfg, "TEST").is_err());

        let create = publication(
            "$JS.API.STREAM.CREATE.ORDERS",
            br#"{"name":"ORDERS","subjects":["orders.*"],"storage":"file"}"#,
        );
        assert!(js
            .publish(&BTreeMap::new(), "$SYS", 1, &create, |_| None)
            .is_none());
        assert_eq!(
            request(&mut js, DEFAULT_ACCOUNT, &create)["config"]["name"],
            "ORDERS"
        );
        let publish = publication("orders.created", b"\0original\xff");
        let ack = request(&mut js, DEFAULT_ACCOUNT, &publish);
        assert_eq!(ack["stream"], "ORDERS");
        assert_eq!(ack["seq"], 1);
        let info = publication("$JS.API.STREAM.INFO.ORDERS", b"{}");
        assert_eq!(request(&mut js, "OTHER", &info)["error"]["code"], 404);
        assert_eq!(
            js.account_stats(DEFAULT_ACCOUNT, false, false, false)
                .unwrap()["messages"],
            1
        );
        assert_eq!(
            js.account_stats("OTHER", false, false, false).unwrap()["messages"],
            0
        );

        js.close();
        assert!(!js.has_accounts());
        let mut js = JetStream::open(&cfg, "TEST").unwrap();
        assert_eq!(
            request(&mut js, DEFAULT_ACCOUNT, &info)["state"]["messages"],
            1
        );
        assert!(!js.has_storage_error());
    }

    #[cfg(unix)]
    #[test]
    fn shared_root_and_exclusive_voter_cannot_overlap() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.jetstream = true;
        cfg.store_dir = root.path().to_owned();
        cfg.accounts.get_mut(DEFAULT_ACCOUNT).unwrap().jetstream = true;
        let voter = std::fs::File::open(root.path()).unwrap();
        fs2::FileExt::try_lock_exclusive(&voter).unwrap();
        assert!(JetStream::open(&cfg, "TEST").is_err());
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
        fs2::FileExt::unlock(&voter).unwrap();
        let mut local = JetStream::open(&cfg, "TEST").unwrap();
        assert!(fs2::FileExt::try_lock_exclusive(&voter).is_err());
        local.close();
        fs2::FileExt::try_lock_exclusive(&voter).unwrap();
    }

    #[test]
    fn transfer_ownership_is_separate_from_ordinary_publish() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.jetstream = true;
        cfg.store_dir = root.path().to_owned();
        cfg.accounts.get_mut(DEFAULT_ACCOUNT).unwrap().jetstream = true;
        let mut js = JetStream::open(&cfg, "TEST").unwrap();
        let not_transfer = publication("orders.created", b"body");
        assert!(js
            .publish_transfer(DEFAULT_ACCOUNT, 1, &not_transfer)
            .is_none());
        let transfer = publication("$JS.SNAPSHOT.ACK.ORDERS.012345678901234567890123.1.0", b"");
        assert!(js.publish_transfer("$SYS", 1, &transfer).is_none());
        let outcome = js.publish_transfer(DEFAULT_ACCOUNT, 1, &transfer).unwrap();
        assert!(outcome.messages.is_empty());
        let ack = js
            .publish(&BTreeMap::new(), DEFAULT_ACCOUNT, 1, &not_transfer, |_| {
                None
            })
            .unwrap();
        assert_eq!(ack, (Outcome::default(), false));
        assert_eq!(
            json!(js.account_names().collect::<Vec<_>>()),
            json!([DEFAULT_ACCOUNT])
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
mod go_file_tests;
