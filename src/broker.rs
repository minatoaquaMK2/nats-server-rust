//! Routing state is serialized; network writers and credential checks run
//! outside the critical section. Every path carries an explicit account.
use crate::{
    auth::{Listener, Principal},
    config::Config,
    js_dispatch::JetStream,
    proto::{Command, Connect, Publication},
    subject, VERSION,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use nats_rust_jetstream::Message;
use nats_rust_routes::{Publication as Routed, Routes};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, Notify};
#[derive(Default, Clone, Copy)]
pub struct Counters {
    pub in_msgs: u64,
    pub in_bytes: u64,
    pub out_msgs: u64,
    pub out_bytes: u64,
}
pub struct Subscription {
    pub pattern: String,
    pub queue: Option<String>,
    pub delivered: u64,
    pub max: u64,
}
pub struct Client {
    pub peer: SocketAddr,
    pub start: DateTime<Utc>,
    pub last: DateTime<Utc>,
    pub opts: Connect,
    pub connected: bool,
    write_deadline_exceeded: bool,
    log: Option<(Arc<crate::logging::Logger>, u64)>,
    system: bool,
    first_pong: bool,
    pub pending: Arc<AtomicUsize>,
    pub send_queue: Arc<crate::send_queue::SendQueue>,
    registered: Instant,
    ping_started: Option<Instant>,
    pub rtt: Duration,
    pub stop: Arc<Notify>,
    limit: usize,
    tx: mpsc::UnboundedSender<Bytes>,
    pub subs: BTreeMap<String, Subscription>,
    pub stats: Counters,
    pub identity: Arc<Principal>,
    pub nonce: String,
    pub ws: bool,
    pub mqtt: bool,
    pub tls: bool,
    pub local: SocketAddr,
    pub grants: HashMap<String, (Instant, usize)>,
}
impl Client {
    pub fn listener(&self) -> Listener {
        if self.mqtt {
            Listener::Mqtt
        } else if self.ws {
            Listener::WebSocket
        } else {
            Listener::Tcp
        }
    }

    pub fn new(
        peer: SocketAddr,
        local: SocketAddr,
        tx: mpsc::UnboundedSender<Bytes>,
        limit: usize,
        ws: bool,
        tls: bool,
    ) -> Self {
        let now = Utc::now();
        Self {
            peer,
            local,
            start: now,
            last: now,
            opts: Connect::default(),
            connected: false,
            write_deadline_exceeded: false,
            log: None,
            system: false,
            first_pong: false,
            pending: Arc::new(AtomicUsize::new(0)),
            send_queue: Arc::default(),
            registered: Instant::now(),
            ping_started: None,
            rtt: Duration::ZERO,
            stop: Arc::new(Notify::new()),
            limit,
            tx,
            subs: BTreeMap::new(),
            stats: Counters::default(),
            identity: Arc::default(),
            nonce: String::new(),
            grants: HashMap::new(),
            ws,
            mqtt: false,
            tls,
        }
    }
    pub fn closed_reason(&self) -> &'static str {
        if self.write_deadline_exceeded {
            "Slow Consumer (Write Deadline)"
        } else {
            "Client Closed"
        }
    }
    pub fn note_ping(&mut self) {
        self.ping_started.get_or_insert_with(Instant::now);
    }
    pub fn send(&self, msg: impl Into<Bytes>) -> bool {
        let bytes = msg.into();
        if let Some((logger, id)) = &self.log {
            logger.outgoing(*id, self.system, &bytes);
        }
        let n = bytes.len();
        let prior = self.pending.fetch_add(n, Ordering::Relaxed);
        self.send_queue.enqueue();
        if prior.saturating_add(n) > self.limit || self.tx.send(bytes).is_err() {
            self.send_queue.rejected();
            self.pending.fetch_sub(n, Ordering::Relaxed);
            self.stop.notify_one();
            return false;
        }
        true
    }
    pub fn err(&self, why: &str) {
        self.send(format!("-ERR '{why}'\r\n"));
    }
    fn ok(&self) {
        if self.opts.verbose {
            self.send("+OK\r\n");
        }
    }
    pub fn sub_count(&self) -> usize {
        self.subs.len()
    }
    fn remove_sub(
        &mut self,
        sid: &str,
        routes: Option<&Routes>,
        interest: &mut crate::interest::Interest,
    ) {
        if let Some(s) = self.subs.remove(sid) {
            interest.removed(&self.identity.account, 1);
            if let Some(r) = routes {
                r.unsubscribe(&self.identity.account, &s.pattern, s.queue.as_deref());
            }
        }
    }
    fn clear(&mut self, routes: Option<&Routes>, interest: &mut crate::interest::Interest) {
        interest.removed(&self.identity.account, self.subs.len());
        if let Some(r) = routes {
            for s in self.subs.values() {
                r.unsubscribe(&self.identity.account, &s.pattern, s.queue.as_deref())
            }
        }
        self.subs.clear();
        self.grants.clear()
    }
    fn grant(&mut self, reply: &str) {
        if let Some((max, ttl)) = self.identity.permissions.response {
            let now = Instant::now();
            if self.grants.len() >= 4096 {
                self.grants.retain(|_, v| v.0 > now)
            }
            if self.grants.len() < 4096 {
                self.grants.insert(reply.into(), (now + ttl, max));
            }
        }
    }
    fn allow_publish(&mut self, subject: &str) -> bool {
        if self.identity.permissions.publish.allowed(subject, None) {
            return true;
        }
        if let Some((expires, left)) = self.grants.get_mut(subject) {
            let ok = *expires > Instant::now() && *left > 0;
            if ok {
                *left -= 1
            }
            if !ok || *left == 0 {
                self.grants.remove(subject);
            }
            return ok;
        }
        false
    }
}
struct Reply {
    account: String,
    subject: String,
    expires: Instant,
}
pub struct Broker {
    pub cfg: Arc<Config>,
    pub log: Arc<crate::logging::Logger>,
    pub dial_reporter: Arc<nats_rust_routes::DialReporter>,
    pub draining: bool,
    pub id: String,
    pub name: String,
    pub start: DateTime<Utc>,
    pub total: u64,
    advisory_seq: u64,
    pub clients: BTreeMap<u64, Client>,
    pub stats: Counters,
    pub closed: std::collections::VecDeque<Value>,
    pub account_stats: BTreeMap<String, Counters>,
    /// Edge kind is fixed during the lifetime of a server: route, gateway or leaf.
    pub edge_stats: BTreeMap<String, Counters>,
    pub account_slow: BTreeMap<String, u64>,
    pub interest: crate::interest::Interest,
    #[cfg(target_os = "linux")]
    pub usage: crate::process_usage::ProcessUsage,
    #[cfg(feature = "replica-ingress")]
    pub(crate) replica: Option<crate::replica_ingress::Ingress>,
    pub(crate) jetstream: JetStream,
    pub replay_wake: Arc<Notify>,
    pub routes: Option<Routes>,
    pub slow: u64,
    pub stale: u64,
    pub http_requests: BTreeMap<String, u64>,
    responses: HashMap<(String, String), Reply>,
    pub last_reload: DateTime<Utc>,
}
impl Broker {
    pub fn new(cfg: Config, id: String) -> std::io::Result<Self> {
        let jetstream = JetStream::open(&cfg, cfg.name.as_ref().unwrap_or(&id))?;
        Self::with_dispatch(cfg, id, jetstream)
    }
    pub(crate) fn with_dispatch(
        cfg: Config,
        id: String,
        jetstream: JetStream,
    ) -> std::io::Result<Self> {
        let name = cfg.name.clone().unwrap_or_else(|| id.clone());
        let now = Utc::now();
        let log = Arc::new(crate::logging::Logger::open(&cfg.log)?);
        let dial_log = log.clone();
        let dial_reporter = Arc::new(nats_rust_routes::DialReporter::new(
            cfg.dial_report,
            move |level, kind, addr, attempt, error| {
                dial_log.event(level, format_args!(
                    "Error trying to connect to {kind} (attempt {attempt}): dial tcp {addr}: {error}"
                ));
            },
        ));
        Ok(Self {
            log,
            dial_reporter,
            draining: false,
            cfg: Arc::new(cfg),
            id,
            name,
            start: now,
            total: 0,
            advisory_seq: 0,
            clients: BTreeMap::new(),
            stats: Counters::default(),
            responses: HashMap::new(),
            closed: Default::default(),
            account_stats: BTreeMap::new(),
            edge_stats: BTreeMap::new(),
            account_slow: BTreeMap::new(),
            interest: Default::default(),
            #[cfg(target_os = "linux")]
            usage: crate::process_usage::ProcessUsage::start(),
            #[cfg(feature = "replica-ingress")]
            replica: None,
            jetstream,
            replay_wake: Arc::new(Notify::new()),
            routes: None,
            slow: 0,
            stale: 0,
            http_requests: BTreeMap::new(),
            last_reload: now,
        })
    }
    pub fn cluster_name(&self) -> Option<String> {
        self.cfg.cluster.as_ref().map(|c| {
            self.routes
                .as_ref()
                .map(|r| r.cluster_name())
                .unwrap_or_else(|| c.cluster_name.clone())
        })
    }
    pub fn info(&self) -> Value {
        let mut info = json!({"server_id":self.id,"server_name":self.name,"version":VERSION,"go":"rust","host":self.cfg.host,"port":self.cfg.port,"headers":self.cfg.headers,"max_payload":self.cfg.max_payload,"proto":1});
        if let Some(ad) = self.cfg.route_options.client_advertise {
            info["host"] = self
                .cfg
                .client_name
                .clone()
                .unwrap_or_else(|| ad.ip().to_string())
                .into();
            if ad.port() != 0 {
                info["port"] = ad.port().into();
            }
        }
        if self.draining {
            info["ldm"] = true.into();
        }
        info["api_lvl"] = nats_rust_jetstream::API_LEVEL.into();
        if self.cfg.requires_auth() {
            info["auth_required"] = true.into()
        }
        if let Some(cluster) = self.cluster_name() {
            info["cluster"] = cluster.into();
            if let Some(routes) = self.routes.as_ref() {
                let urls = routes.client_connect_urls();
                if !urls.is_empty() {
                    info["connect_urls"] = json!(urls);
                }
            }
        }
        if let Some(tls) = self.cfg.transports.tls.as_ref() {
            info["tls_required"] = true.into();
            if tls.requires_client_certificate() {
                info["tls_verify"] = true.into()
            }
        }
        #[cfg(feature = "replica-ingress")]
        if let Some(ingress) = &self.replica {
            info["jetstream"] = ingress.advertised().into();
        }
        if self.cfg.jetstream && self.jetstream.has_accounts() {
            info["jetstream"] = true.into();
        }
        info
    }
    pub fn begin_drain(&mut self) {
        self.draining = true;
        for (&id, c) in &self.clients {
            if c.connected && c.opts.protocol >= 1 && !c.mqtt {
                let info = self.client_info(id, c);
                c.send(format!("INFO {info}\r\n"));
            }
        }
    }
    pub fn broadcast_discovery(&self) {
        if self.cfg.cluster.is_none() {
            return;
        }
        self.send_discovery(&self.info());
    }
    pub(crate) fn send_discovery(&self, info: &Value) {
        for (&id, c) in &self.clients {
            if c.connected && c.first_pong && c.opts.protocol == 1 && !c.ws && !c.mqtt {
                let mut update = info.clone();
                update["client_id"] = id.into();
                update["client_ip"] = c.peer.ip().to_string().into();
                c.send(format!("INFO {update}\r\n"));
            }
        }
    }
    fn client_info(&self, id: u64, client: &Client) -> Value {
        let mut info = self.info();
        if self.cfg.auth_for(client.listener()).required() {
            info["auth_required"] = true.into();
        } else {
            info.as_object_mut().unwrap().remove("auth_required");
        }
        info["client_id"] = id.into();
        info["client_ip"] = client.peer.ip().to_string().into();
        if client.ws {
            info["host"] = client.local.ip().to_string().into();
            info["port"] = client.local.port().into()
        }
        if client.ws {
            let map = info.as_object_mut().unwrap();
            map.remove("connect_urls");
            map.remove("tls_required");
            map.remove("tls_verify");
            if client.tls {
                info["tls_required"] = true.into();
                info["tls_available"] = true.into();
                if self
                    .cfg
                    .transports
                    .ws
                    .as_ref()
                    .and_then(|w| w.2.tls.as_ref())
                    .is_some_and(|t| t.requires_client_certificate())
                {
                    info["tls_verify"] = true.into()
                }
            }
        }
        info
    }
    pub fn register(&mut self, mut client: Client) -> Option<(u64, String)> {
        if self.draining || self.clients.len() >= self.cfg.max_clients {
            return None;
        }
        self.total += 1;
        let id = self.total;
        let mut info = self.client_info(id, &client);
        if self.cfg.auth_for(client.listener()).challenge {
            client.nonce = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>());
            info["nonce"] = client.nonce.clone().into()
        }
        client.log = Some((self.log.clone(), id));
        self.log.event(
            "DBG",
            format_args!("{} - cid:{id} - Client connection created", client.peer),
        );
        self.clients.insert(id, client);
        Some((id, format!("INFO {info}\r\n")))
    }
    fn advisory(&mut self, id: u64, removed: Option<&Client>) {
        let Some(system) = self.cfg.sys.clone() else {
            return;
        };
        let Some(c) = removed
            .or_else(|| self.clients.get(&id))
            .filter(|c| c.connected)
        else {
            return;
        };
        self.advisory_seq = self.advisory_seq.wrapping_add(1);
        let event = crate::system::lifecycle(self, id, c, removed.is_some(), self.advisory_seq);
        self.log.advisory(&event.subject);
        self.dispatch(0, &system, &event, None, None);
    }
    /// The queue writer calls this once per timed-out attempt. A stale
    /// callback after a session has ended must not add a phantom slow client.
    pub(crate) fn record_write_timeout(&mut self, id: u64, retry: bool) -> bool {
        let Some(client) = self.clients.get_mut(&id) else {
            return false;
        };
        if !client.connected {
            return false;
        }
        client.write_deadline_exceeded = !retry;
        let count = self
            .account_slow
            .entry(client.identity.account.clone())
            .or_default();
        *count = count.saturating_add(1);
        self.slow = self.slow.saturating_add(1);
        self.log.event(
            "INF",
            format_args!(
                "{} - cid:{id} - Slow Consumer: WriteDeadline exceeded",
                client.peer
            ),
        );
        true
    }
    pub fn remove(&mut self, id: u64) {
        if let Some(mut c) = self.clients.remove(&id) {
            self.jetstream.disconnect(&c.identity.account, id);
            self.log.event(
                "DBG",
                format_args!("{} - cid:{id} - Client connection closed", c.peer),
            );
            if self.cfg.max_closed > 0 && c.connected {
                while self.closed.len() >= self.cfg.max_closed {
                    self.closed.pop_front();
                }
                let now = Utc::now();
                let mut row = crate::monitor::connection(id, &c, now);
                row["stop"] = json!(now);
                row["reason"] = c.closed_reason().into();
                row["authorized_user"] = c.identity.name.clone().into();
                self.closed.push_back(row)
            }
            c.clear(self.routes.as_ref(), &mut self.interest);
            self.advisory(id, Some(&c));
        }
    }
    pub fn reload(&mut self, cfg: Config) -> Result<(), String> {
        #[cfg(feature = "replica-ingress")]
        if self.replica.is_some() {
            return Err("replica ingress requires restart".into());
        }
        if !self.cfg.reloadable(&cfg) {
            return Err("configuration change requires restart".into());
        }
        self.log
            .update(&cfg.log, false)
            .map_err(|e| e.to_string())?;
        let auth_changed = self.cfg.auth != cfg.auth;
        if auth_changed {
            // Revoke before switching policies; queued work must not survive a change
            // of account ownership or a removal of credentials.
            let ids: Vec<_> = self.clients.keys().copied().collect();
            for id in ids {
                let c = &self.clients[&id];
                c.err("Authorization Violation");
                c.stop.notify_one();
                self.remove(id)
            }
            self.responses.clear()
        }
        for c in self.clients.values_mut() {
            c.limit = cfg.max_pending
        }
        self.jetstream.set_pending_budget(cfg.max_pending);
        self.interest.clear();
        let previous = self.cfg.dial_report;
        self.dial_reporter.update(cfg.dial_report);
        if previous.connect != cfg.dial_report.connect {
            self.log.event(
                "INF",
                format_args!(
                    "Reloaded: connect_error_reports = {}",
                    cfg.dial_report.connect
                ),
            );
        }
        if previous.reconnect != cfg.dial_report.reconnect {
            self.log.event(
                "INF",
                format_args!(
                    "Reloaded: reconnect_error_reports = {}",
                    cfg.dial_report.reconnect
                ),
            );
        }
        self.cfg = Arc::new(cfg);
        self.last_reload = Utc::now();
        Ok(())
    }
    pub fn connect(
        &mut self,
        id: u64,
        mut opts: Connect,
        identity: Option<Arc<Principal>>,
        snapshot: &Config,
    ) -> bool {
        let Some(client) = self.clients.get_mut(&id) else {
            return false;
        };
        let listener = client.listener();
        let Some(identity) = identity.filter(|_| {
            snapshot.authority_for(listener) == self.cfg.authority_for(listener)
                && snapshot.auth_for(listener) == self.cfg.auth_for(listener)
        }) else {
            client.err("Authorization Violation");
            return false;
        };
        if !(0..=1).contains(&opts.protocol) {
            client.err("invalid client protocol");
            return false;
        }
        opts.headers &= self.cfg.headers;
        if opts.no_responders && !opts.headers {
            client.err("no responders requires headers support");
            return false;
        }
        opts.pass = String::new();
        opts.auth_token = String::new();
        opts.sig = String::new();
        opts.jwt = String::new();
        // The socket ID can survive an accepted CONNECT, not a previous
        // upload, request or delegated download lifetime on that socket.
        self.jetstream.disconnect(&client.identity.account, id);
        if client.connected {
            client.clear(self.routes.as_ref(), &mut self.interest)
        }
        client.system = self.cfg.sys.as_ref() == Some(&identity.account);
        self.log.connection(id, client.system);
        if !client.connected {
            // Same initial estimate as upstream CONNECT; subsequent PONGs
            // measure an actual server-initiated round trip.
            client.rtt = client.registered.elapsed();
        }
        client.opts = opts;
        client.connected = true;
        client.identity = identity;
        client.ok();
        self.advisory(id, None);
        true
    }
    pub fn handle(&mut self, id: u64, command: Command) -> bool {
        let Some(client) = self.clients.get_mut(&id) else {
            return false;
        };
        if !client.connected && self.cfg.auth_for(client.listener()).required() {
            client.err("Authorization Violation");
            return false;
        }
        client.last = Utc::now();
        self.log.incoming(id, client.system, &command);
        match command {
            Command::Connect(_) => return false, // only via connect() after credential checks
            Command::Ping => {
                client.send("PONG\r\n");
                // A topology change may have occurred between registration
                // and CONNECT, when protocol support was not known. Like Go,
                // put the current account-aware INFO AFTER the first PONG.
                if client.connected && !client.first_pong {
                    client.first_pong = true;
                    if client.opts.protocol >= 1 && !client.mqtt {
                        let c = &self.clients[&id];
                        let mut info = self.client_info(id, c);
                        info["connect_info"] = true.into();
                        info["remote_account"] = c.identity.account.clone().into();
                        if self.cfg.sys.as_ref() == Some(&c.identity.account) {
                            info["acc_is_sys"] = true.into();
                        }
                        c.send(format!("INFO {info}\r\n"));
                    }
                }
            }
            Command::Pong => {
                if let Some(start) = client.ping_started.take() {
                    client.rtt = start.elapsed();
                }
            }
            Command::Ignore => {}
            Command::Sub {
                pattern,
                queue,
                sid,
            } => {
                if self.cfg.max_subs != 0 && client.subs.len() >= self.cfg.max_subs {
                    client.err("maximum subscriptions exceeded");
                    return true;
                }
                if !subject::valid(&pattern, false) {
                    client.err("Invalid Subject");
                    return true;
                }
                if self.cfg.max_tokens > 0 && pattern.split('.').count() > self.cfg.max_tokens {
                    client.err(&format!(
                        "Permissions Violation for Subscription to \"{pattern}\", too many tokens"
                    ));
                    return true;
                }
                if !client
                    .identity
                    .permissions
                    .subscribe
                    .allowed(&pattern, queue.as_deref())
                {
                    let detail = queue
                        .as_ref()
                        .map(|q| format!(" using queue \"{q}\""))
                        .unwrap_or_default();
                    client.err(&format!(
                        "Permissions Violation for Subscription to \"{pattern}\"{detail}"
                    ));
                    return true;
                }
                if let std::collections::btree_map::Entry::Vacant(e) = client.subs.entry(sid) {
                    if let Some(r) = self.routes.as_ref() {
                        r.subscribe(&client.identity.account, &pattern, queue.as_deref())
                    }
                    self.interest.inserted(&client.identity.account);
                    e.insert(Subscription {
                        pattern,
                        queue,
                        delivered: 0,
                        max: 0,
                    });
                }
                client.ok();
            }
            Command::Unsub { sid, max } => {
                if let Some(s) = client.subs.get_mut(&sid) {
                    let maximum = max.unwrap_or(0);
                    if crate::delivery::keep_subscription(s.delivered, maximum, true) {
                        s.max = maximum
                    } else {
                        client.remove_sub(&sid, self.routes.as_ref(), &mut self.interest);
                    }
                }
                client.ok();
            }
            Command::Pub(mut p) => {
                if client.opts.pedantic && !subject::valid(&p.subject, true) {
                    client.err("Invalid Publish Subject");
                    return true;
                }
                if !client.allow_publish(&p.subject) {
                    client.err(&format!(
                        "Permissions Violation for Publish to \"{}\"",
                        p.subject
                    ));
                    return true;
                }
                let acct = client.identity.account.clone();
                let report = client.opts.no_responders;
                client.ok();
                for s in [
                    &mut client.stats,
                    &mut self.stats,
                    self.account_stats.entry(acct.clone()).or_default(),
                ] {
                    s.in_msgs += 1;
                    s.in_bytes += p.size() as u64
                }
                if let Some(mapping) = self
                    .cfg
                    .accounts
                    .get(&acct)
                    .and_then(|a| a.apply_mappings(&p.subject))
                {
                    p.subject = mapping
                }
                let sent = self.publish(id, &acct, &p);
                if !sent && report {
                    if let Some(reply) = p.reply.as_deref() {
                        self.no_responders(id, reply, &p.subject)
                    }
                }
            }
        }
        true
    }
    pub(crate) fn no_responders(&self, id: u64, reply: &str, subject: &str) {
        let c = &self.clients[&id];
        if let Some((sid, _)) = c
            .subs
            .iter()
            .find(|(_, s)| s.queue.is_none() && subject::matches(&s.pattern, reply))
        {
            let headers = Bytes::from(format!("NATS/1.0 503\r\nNats-Subject: {subject}\r\n\r\n"));
            c.send(
                Publication {
                    subject: reply.to_owned(),
                    reply: None,
                    headers,
                    payload: Bytes::new(),
                }
                .encode(sid, true),
            );
        }
    }
    pub fn next_replay_tick(&self) -> Option<tokio::time::Instant> {
        self.jetstream
            .replay_wait()
            .map(|wait| tokio::time::Instant::now() + wait)
    }
    pub fn tick(&mut self) {
        let now = Instant::now();
        self.responses.retain(|_, r| r.expires > now);
        for (acct, msgs) in self.jetstream.tick(&self.clients) {
            self.generated(&acct, msgs)
        }
    }
    fn generated(&mut self, account: &str, msgs: Vec<Message>) {
        for msg in msgs {
            let p = Publication {
                subject: msg.subject,
                reply: msg.reply,
                headers: msg.headers.into(),
                payload: msg.payload.into(),
            };
            self.dispatch_inner(
                0,
                account,
                &p,
                msg.original_subject.as_deref(),
                None,
                msg.target_client,
            );
        }
    }
    fn publish(&mut self, id: u64, acct: &str, p: &Publication) -> bool {
        if let Some(result) = self.jetstream.publish_transfer(acct, id, p) {
            self.generated(acct, result.messages);
            return result.handled;
        }
        if p.subject.starts_with("_R_.") {
            if let Some(r) = self.responses.remove(&(acct.into(), p.subject.clone())) {
                if r.expires > Instant::now() {
                    let mut reply = p.clone();
                    reply.subject = r.subject;
                    return self.dispatch(0, &r.account, &reply, None, None);
                }
            }
        }
        let mut sent = self.dispatch(id, acct, p, None, None);
        #[cfg(feature = "replica-ingress")]
        {
            let admitted = crate::replica_ingress::enqueue(self, id, acct, p, sent);
            sent |= admitted;
        }
        if p.subject.starts_with("$SYS.REQ.") {
            if let Some(inbox) = p.reply.as_ref().filter(|s| subject::valid(s, true)) {
                if let Some(result) = crate::system::answer(self, id, p) {
                    // A filtered fan-out request has a server handler but no
                    // response from this server, not a no-responders status.
                    sent = true;
                    if let crate::system::Answer::Emit(result) = result {
                        let response = Publication {
                            subject: inbox.clone(),
                            reply: None,
                            headers: Bytes::new(),
                            payload: Bytes::from(result.to_string()),
                        };
                        self.dispatch(0, acct, &response, None, None);
                    }
                }
            }
        }
        if let Some((result, replay_changed)) =
            self.jetstream.publish(&self.clients, acct, id, p, |subj| {
                Self::snapshot_receiver(&self.clients, acct, id, subj)
            })
        {
            if replay_changed {
                self.replay_wake.notify_one();
            }
            sent |= result.handled;
            self.generated(acct, result.messages);
        }
        let cfg = self.cfg.clone();
        if let Some(a) = cfg.accounts.get(acct) {
            for export in &a.streams {
                if let Some(subject) =
                    subject::transform(&export.source, &export.target, &p.subject)
                {
                    let mut out = p.clone();
                    out.subject = subject;
                    out.reply = None;
                    sent |= self.dispatch(0, &export.account, &out, None, None);
                }
            }
            for service in &a.services {
                if let Some(subject) =
                    subject::transform(&service.source, &service.target, &p.subject)
                {
                    let mut out = p.clone();
                    out.subject = subject;
                    if let Some(reply) = &p.reply {
                        if self.responses.len() >= 65536 {
                            continue;
                        }
                        let routed =
                            format!("_R_.{}", URL_SAFE_NO_PAD.encode(rand::random::<[u8; 18]>()));
                        self.responses.insert(
                            (service.account.clone(), routed.clone()),
                            Reply {
                                account: acct.into(),
                                subject: reply.clone(),
                                expires: Instant::now() + Duration::from_secs(120),
                            },
                        );
                        out.reply = Some(routed)
                    }
                    sent |= self.dispatch(0, &service.account, &out, None, None);
                }
            }
        }
        sent
    }
    fn snapshot_receiver(
        clients: &BTreeMap<u64, Client>,
        account: &str,
        requester: u64,
        deliver: &str,
    ) -> Option<u64> {
        let eligible = |c: &Client, exact: bool| {
            c.identity.account == account
                && c.subs.values().any(|s| {
                    s.queue.is_none()
                        && (s.pattern == deliver
                            || (!exact && subject::matches(&s.pattern, deliver)))
                        && !c.identity.permissions.subscribe.denied(deliver, None)
                })
        };
        if clients.get(&requester).is_some_and(|c| eligible(c, false)) {
            return Some(requester);
        }
        let mut receivers = clients
            .iter()
            .filter(|(_, c)| eligible(c, true))
            .map(|(&cid, _)| cid);
        let first = receivers.next().unwrap_or(requester);
        if receivers.next().is_some() {
            None
        } else {
            Some(first)
        }
    }
    pub fn inbound(&mut self, msg: Routed) {
        if !self.cfg.accounts.contains_key(&msg.account) {
            return;
        }
        let edge = self.edge_stats.entry(msg.account.clone()).or_default();
        edge.in_msgs = edge.in_msgs.saturating_add(1);
        edge.in_bytes = edge
            .in_bytes
            .saturating_add((msg.headers.len() + msg.payload.len()) as u64);
        let p = Publication {
            subject: msg.subject,
            reply: msg.reply,
            headers: msg.headers,
            payload: msg.payload,
        };
        self.dispatch(0, &msg.account, &p, None, Some(&msg.queues));
    }
    fn dispatch(
        &mut self,
        from: u64,
        account: &str,
        p: &Publication,
        wire: Option<&str>,
        remote: Option<&[String]>,
    ) -> bool {
        self.dispatch_inner(from, account, p, wire, remote, 0)
    }
    #[cfg(feature = "replica-ingress")]
    pub(crate) fn reply_to_replica_client(
        &mut self,
        id: u64,
        reply: &Publication,
        original: Option<&str>,
    ) {
        self.dispatch_inner(0, crate::auth::DEFAULT_ACCOUNT, reply, original, None, id);
    }
    fn dispatch_inner(
        &mut self,
        from: u64,
        account: &str,
        p: &Publication,
        wire: Option<&str>,
        remote: Option<&[String]>,
        target: u64,
    ) -> bool {
        let mut groups: HashMap<String, Vec<(u64, String)>> = HashMap::new();
        let mut recipients = Vec::new();
        let candidates = self.interest.lookup(
            account,
            &p.subject,
            &self.clients,
            self.cfg.disable_sublist_cache,
        );
        for (cid, sid) in candidates.iter() {
            // The cached lookup is account-wide; transfers are connection-local.
            // Filter after the lookup so ordinary delivery retains the full set.
            if target != 0 && *cid != target {
                continue;
            }
            let Some(c) = self.clients.get(cid) else {
                continue;
            };
            let Some(s) = c.subs.get(sid) else { continue };
            if c.identity.account != account
                || *cid == from && !c.opts.echo
                || c.identity
                    .permissions
                    .subscribe
                    .denied(&p.subject, s.queue.as_deref())
            {
                continue;
            }
            let item = (*cid, sid.clone());
            if let Some(q) = s.queue.as_ref() {
                if remote.is_none_or(|which| which.contains(q)) {
                    groups.entry(q.clone()).or_default().push(item)
                }
            } else {
                recipients.push(item)
            }
        }
        let mut sent = false;
        if target == 0 && remote.is_none() {
            if let Some(r) = &self.routes {
                let count = groups
                    .iter()
                    .map(|(k, members)| (k.clone(), members.len()))
                    .collect();
                let (delivered, selected) = r.publish_counted(
                    Routed {
                        account: account.into(),
                        subject: p.subject.clone(),
                        reply: p.reply.clone(),
                        headers: p.headers.clone(),
                        payload: p.payload.clone(),
                        queues: Vec::new(),
                    },
                    &count,
                );
                if delivered != 0 {
                    sent = true;
                    let edge = self.edge_stats.entry(account.into()).or_default();
                    edge.out_msgs = edge.out_msgs.saturating_add(delivered as u64);
                    let size = (p.headers.len() + p.payload.len()) as u64;
                    edge.out_bytes = edge
                        .out_bytes
                        .saturating_add(size.saturating_mul(delivered as u64));
                }
                for group in selected {
                    groups.remove(&group);
                }
            }
        }
        for (_, mut members) in groups {
            let i = rand::random::<usize>() % members.len();
            recipients.push(members.swap_remove(i))
        }
        let mut p = p.clone();
        if let Some(w) = wire {
            p.subject = w.to_owned()
        }
        for (id, sid) in recipients {
            let c = self.clients.get_mut(&id).unwrap();
            if c.send(p.encode(&sid, c.opts.headers)) {
                sent = true;
                if let Some(reply) = &p.reply {
                    c.grant(reply)
                }
                let s = c.subs.get_mut(&sid).unwrap();
                s.delivered = s.delivered.saturating_add(1);
                if !crate::delivery::keep_subscription(s.delivered, s.max, false) {
                    c.remove_sub(&sid, self.routes.as_ref(), &mut self.interest);
                }
                let sz = p.payload.len() + if c.opts.headers { p.headers.len() } else { 0 };
                for stats in [
                    &mut c.stats,
                    &mut self.stats,
                    self.account_stats.entry(account.into()).or_default(),
                ] {
                    stats.out_msgs += 1;
                    stats.out_bytes += sz as u64
                }
            } else {
                let dropped = self.account_slow.entry(account.into()).or_default();
                *dropped = dropped.saturating_add(1);
                self.slow = self.slow.saturating_add(1);
            }
        }
        sent
    }
}

#[cfg(test)]
mod lifetime {
    #[test]
    fn delivery_budget_boundaries() {
        use crate::delivery::keep_subscription;
        for delivered in (0..=255u64).chain([u64::MAX - 1, u64::MAX]) {
            for maximum in (0..=255u64).chain([u64::MAX - 1, u64::MAX]) {
                let remaining = maximum.saturating_sub(delivered);
                assert_eq!(keep_subscription(delivered, maximum, true), remaining != 0);
                assert_eq!(
                    keep_subscription(delivered, maximum, false),
                    maximum == 0 || remaining != 0
                );
            }
        }
    }
}
