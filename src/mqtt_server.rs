//! Standalone MQTT 3.1.1 adapter. Both protocol directions use
//! the same authenticated Broker as native clients. No socket back-channel,
//! privileged internal user or second MQTT server is involved.
use crate::{
    auth::{Listener as AuthListener, Principal},
    broker::{Broker, Client},
    config::Config,
    proto::{Command, Connect, Publication},
    subject,
    transport_config::MqttOptions,
    verify_login, Session, Shared,
};
use bytes::Bytes;
use nats_rust_transports::{
    mqtt::{self, Decoder, Flow, Packet, Protocol, Publish, QoS},
    BoxIo,
};
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::{mpsc, Mutex, Notify},
    time::{self, timeout, timeout_at, Instant},
};

#[path = "mqtt_store.rs"]
mod store;
use store::{Record, Store};
#[path = "mqtt_sessions.rs"]
mod sessions;
use sessions::{Key, Message, Reply, Saved, SEND_BATCH};

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid or unsupported MQTT operation",
    )
}
fn denied() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}
fn closed() -> io::Error {
    io::ErrorKind::NotConnected.into()
}

pub struct Listener {
    socket: TcpListener,
    state: Arc<Mutex<State>>,
}

struct State {
    // Current ownership is separate from the durable session. Closing an old
    // socket after takeover must not clear the new owner or its pending state.
    live: BTreeMap<Key, Live>,
    durable: sessions::Store,
    retained: Store,
}

struct Live {
    id: u64,
    notify: Arc<Notify>,
}

impl State {
    fn own(&self, key: &Key, id: u64) -> io::Result<()> {
        if self.live.get(key).is_some_and(|active| active.id == id) {
            Ok(())
        } else {
            Err(closed())
        }
    }
}

impl Listener {
    pub async fn bind(cfg: &Config) -> io::Result<Option<Self>> {
        let Some(settings) = &cfg.transports.mqtt else {
            return Ok(None);
        };
        cfg.transports
            .validate_mqtt(
                cfg.jetstream,
                cfg.cluster.is_some() || cfg.leaf.is_some() || cfg.gateway.is_some(),
            )
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
        if !cfg.headers {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MQTT requires NATS headers for QoS metadata",
            ));
        }
        crate::storage_guard::validate(&cfg.store_dir)?;
        let retained = Store::open(&cfg.store_dir, cfg.max_payload)?;
        let durable = sessions::Store::open(&cfg.store_dir)?;
        let socket = TcpListener::bind((settings.host.as_str(), settings.port)).await?;
        Ok(Some(Self {
            socket,
            state: Arc::new(Mutex::new(State {
                live: BTreeMap::new(),
                durable,
                retained,
            })),
        }))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    pub async fn run(self, shared: Shared) {
        // Dropping this set cancels all live MQTT clients on embedded/server shutdown.
        let mut clients = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                Some(_) = clients.join_next(), if !clients.is_empty() => {}
                accepted = self.socket.accept() => {
                    let Ok((stream,peer)) = accepted else { break; };
                    let state = self.state.clone();
                    let shared = shared.clone();
                    clients.spawn(async move {
                        let _ = serve(stream, peer, shared, state).await;
                    });
                }
            }
        }
    }
}

async fn wait(until: Option<Instant>) {
    match until {
        Some(deadline) => time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn write(io: &mut BoxIo, duration: Duration, bytes: &[u8]) -> io::Result<()> {
    timeout(duration, async {
        io.write_all(bytes).await?;
        io.flush().await
    })
    .await?
}

async fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Shared,
    state: Arc<Mutex<State>>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let local = stream.local_addr()?;
    let cfg = shared.lock().unwrap().cfg.clone();
    let settings = cfg.transports.mqtt.clone().ok_or_else(closed)?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut client = Client::new(
        peer,
        local,
        tx,
        cfg.max_pending,
        false,
        settings.tls.is_some(),
    );
    client.mqtt = true;
    let pending = client.pending.clone();
    let queue = client.send_queue.clone();
    let stop = client.stop.clone();
    let (id, _) = {
        let mut broker = shared.lock().unwrap();
        if !Arc::ptr_eq(&cfg, &broker.cfg) {
            return Err(closed());
        }
        broker.register(client).ok_or_else(closed)?
    };
    let _guard = Session {
        shared: shared.clone(),
        id,
    };
    let mut io: BoxIo = match &settings.tls {
        Some(tls) => tls.wrap(stream).await?,
        None => Box::new(stream),
    };
    let mut decoder = Decoder::new(cfg.max_payload);
    // Begin the application authentication window only after TLS completes.
    let expires = Instant::now() + cfg.auth_timeout_for(AuthListener::Mqtt);
    let Packet::Connect(mut hello) = timeout_at(expires, decoder.next(&mut io)).await?? else {
        return Err(invalid());
    };
    if hello.protocol != Protocol::V4 || !hello.clean_session && hello.client_id.is_empty() {
        let reason = if hello.protocol != Protocol::V4 { 1 } else { 2 };
        return write(&mut io, cfg.timeout, &[0x20, 2, 0, reason]).await;
    }
    let client_id = if hello.client_id.is_empty() {
        format!("auto-{id}-{:032x}", rand::random::<u128>())
    } else {
        hello.client_id
    };
    let mut opts = Connect {
        verbose: false,
        headers: true,
        name: client_id.clone(),
        lang: "mqtt".into(),
        version: "3.1.1".into(),
        ..Connect::default()
    };
    if let Some(login) = hello.login.take() {
        opts.user = login.username;
        opts.auth_token = login.password.clone();
        opts.pass = login.password;
    }
    let auth = cfg.auth_for(AuthListener::Mqtt).clone();
    let (opts, identity) =
        verify_login(opts, String::new(), auth, AuthListener::Mqtt, expires).await?;
    let Some(identity) = identity else {
        return write(&mut io, cfg.timeout, &[0x20, 2, 0, 5]).await;
    };
    let account = identity.account.clone();
    let will = hello.last_will.take().map(|will| {
        let mut p = Publish::from_bytes(will.topic, will.qos, will.message);
        p.retain = will.retain;
        p
    });
    if let Some(will) = &will {
        let target = mqtt::subject(&will.topic, false)?;
        if !identity.permissions.publish.allowed(&target, None)
            || (settings.reject_qos2 && will.qos == QoS::ExactlyOnce)
        {
            return write(&mut io, cfg.timeout, &[0x20, 2, 0, 5]).await;
        }
    }
    let owner = (account.clone(), client_id);
    let persistent = !hello.clean_session;
    let wake = Arc::new(Notify::new());
    let admitted = {
        let mut state = state.lock().await;
        let mut broker = shared.lock().unwrap();
        (|| {
            if !broker.jetstream.enabled_for(&account) || persistent && !durable_policy(&broker.cfg)
            {
                return Err(3);
            }
            let stored = state.durable.view().map_err(|_| 3)?.get(&owner);
            // A client ID is not a credential. Same-account users with
            // different permissions must not inherit cached messages.
            let token_protected = broker.cfg.auth_for(AuthListener::Mqtt).token.is_some();
            let authority = broker.cfg.authority_for(AuthListener::Mqtt);
            if stored.is_some_and(|s| {
                s.principal != identity.name
                    || s.token_protected != token_protected
                    || s.authority != authority
            }) {
                return Err(5);
            }
            let present = persistent && stored.is_some();
            let mut subscriptions = BTreeMap::new();
            let mut serial = 0;
            let mut deadlines = BTreeMap::new();
            if !broker.connect(id, opts, Some(identity.clone()), &cfg) {
                return Err(5);
            }
            if let Some(saved) = stored.filter(|_| present) {
                validate_resume(&broker.cfg, &identity, &settings, saved).map_err(|_| 5)?;
                for (path, &qos) in &saved.filters {
                    let entries = install(
                        &mut broker,
                        id,
                        &mut serial,
                        mqtt::patterns(path).map_err(|_| 5)?,
                    )
                    .map_err(|_| 5)?;
                    subscriptions.insert(path.clone(), Subscription::new(path, entries, qos));
                }
                deadlines = saved.deadlines(settings.ack_wait);
            }
            if !persistent && stored.is_some() || persistent && !present {
                state
                    .durable
                    .edit(|records| {
                        if persistent {
                            records.add(&owner, identity.name.clone(), token_protected, authority)
                        } else {
                            records.remove(&owner);
                            Ok(())
                        }
                    })
                    .map_err(|_| 3)?;
            }
            if let Some(old) = state.live.insert(
                owner.clone(),
                Live {
                    id,
                    notify: wake.clone(),
                },
            ) {
                if let Some(c) = broker.clients.get(&old.id) {
                    c.stop.notify_one();
                }
                broker.remove(old.id);
            }
            Ok((present, subscriptions, serial, deadlines))
        })()
    };
    let (present, subscriptions, serial, deadlines) = match admitted {
        Ok(v) => v,
        Err(code) => {
            return write(&mut io, cfg.timeout, &[0x20, 2, 0, code]).await;
        }
    };
    let keep =
        (hello.keep_alive != 0).then(|| Duration::from_millis(1500 * u64::from(hello.keep_alive)));
    let mut connection = Connection {
        id,
        account,
        owner: owner.clone(),
        shared,
        state: state.clone(),
        flow: Flow::new(settings.max_pending, cfg.max_pending, settings.ack_wait),
        settings,
        subscriptions,
        serial,
        persistent: persistent.then_some(Persistent {
            deadlines,
            wake: wake.clone(),
        }),
    };
    let result = async {
        write(&mut io, cfg.timeout, &[0x20, 2, u8::from(present), 0]).await?;
        if persistent {
            wake.notify_one();
        }
        let mut expires = keep.map(|d| Instant::now() + d);
        loop {
            let mut _writing = None;
            let frames = tokio::select! {
                _=stop.notified() => return Err(closed()),
                _=wait(expires) => return Err(io::ErrorKind::TimedOut.into()),
                _=wait(connection.next_retry()) => connection.retry().await?,
                _=wake.notified(), if persistent => connection.retry().await?,
                next=decoder.next(&mut io) => {
                    expires = keep.map(|d|Instant::now()+d);
                    match next? {
                        Packet::Disconnect => return Ok(()),
                        packet => connection.packet(packet).await?,
                    }
                }
                bytes=rx.recv() => {
                    let bytes=bytes.ok_or_else(closed)?;
                    _writing = Some(queue.begin_write());
                    pending.fetch_sub(bytes.len(),Ordering::Relaxed);
                    connection.delivery(bytes)?.into_iter().collect()
                }
            };
            for frame in frames {
                tokio::select! {
                    _ = stop.notified() => return Err(closed()),
                    outcome = write(&mut io, cfg.timeout, &frame) => outcome?,
                }
            }
        }
    }
    .await;
    if result.is_err() {
        if let Some(will) = will {
            let _ = connection.publish(will, None).await;
        }
    }
    {
        let mut state = state.lock().await;
        if state.own(&owner, id).is_ok() {
            state.live.remove(&owner);
        }
    }
    let _ = timeout(cfg.timeout, io.shutdown()).await;
    result
}

struct Subscription {
    // All broker SIDs for one filter (a/# also includes its parent a).
    entries: Vec<(String, String)>,
    qos: u8,
    reserved: bool,
}

impl Subscription {
    fn new(path: &str, entries: Vec<(String, String)>, qos: u8) -> Self {
        Self {
            entries,
            qos,
            reserved: path.starts_with(['+', '#']),
        }
    }

    fn accepts(&self, subject: &str) -> bool {
        !(self.reserved && subject.starts_with('$'))
            && self
                .entries
                .iter()
                .any(|(_, pattern)| subject::matches(pattern, subject))
    }
}

struct Connection {
    id: u64,
    account: String,
    owner: Key,
    shared: Shared,
    state: Arc<Mutex<State>>,
    flow: Flow,
    settings: MqttOptions,
    subscriptions: BTreeMap<String, Subscription>,
    serial: u64,
    persistent: Option<Persistent>,
}

struct Persistent {
    // Transport-level timers are recomputed on each connection.
    deadlines: BTreeMap<u16, Instant>,
    wake: Arc<Notify>,
}

fn durable_policy(cfg: &Config) -> bool {
    cfg.headers
        && cfg.cluster.is_none()
        && cfg.leaf.is_none()
        && cfg.gateway.is_none()
        && cfg
            .accounts
            .values()
            .all(|a| a.mappings.is_empty() && a.services.is_empty() && a.streams.is_empty())
}

fn stored_principal(cfg: &Config, account: &str, name: &str) -> Option<Arc<Principal>> {
    let policy = cfg.auth_for(AuthListener::Mqtt);
    if name.is_empty()
        && (policy.token.is_some() || policy.users.is_empty())
        && account == crate::auth::DEFAULT_ACCOUNT
    {
        return Some(Arc::default());
    }
    let user = policy.users.get(name)?;
    (!user.nkey
        && policy.token.is_none()
        && user.identity.account == account
        && user.permits(AuthListener::Mqtt))
    .then(|| user.identity.clone())
}

fn permitted_filter(cfg: &Config, identity: &Principal, patterns: &[String]) -> bool {
    patterns.iter().all(|p| {
        subject::valid(p, false)
            && (cfg.max_tokens == 0 || p.split('.').count() <= cfg.max_tokens)
            && identity.permissions.subscribe.allowed(p, None)
    })
}

fn filter_accepts(filter: &str, target: &str, patterns: &[String]) -> bool {
    !(filter.starts_with(['+', '#']) && target.starts_with('$'))
        && patterns.iter().any(|p| subject::matches(p, target))
}

fn filter_matches(filter: &str, target: &str) -> bool {
    mqtt::patterns(filter).is_ok_and(|p| filter_accepts(filter, target, &p))
}

fn validate_resume(
    cfg: &Config,
    identity: &Principal,
    settings: &MqttOptions,
    saved: &Saved,
) -> io::Result<()> {
    let mut count = 0;
    for (filter, qos) in &saved.filters {
        let patterns = mqtt::patterns(filter)?;
        if !permitted_filter(cfg, identity, &patterns) || *qos == 2 && settings.downgrade_qos2 {
            return Err(denied());
        }
        count += patterns.len();
    }
    if cfg.max_subs > 0 && count > cfg.max_subs {
        return Err(denied());
    }
    for message in saved.incoming.values() {
        let target = mqtt::subject(&message.topic, false)?;
        if settings.reject_qos2
            || !identity.permissions.publish.allowed(&target, None)
            || message.payload.len().saturating_add(25) > cfg.max_payload
        {
            return Err(denied());
        }
    }
    for entry in &saved.outgoing {
        let target = mqtt::subject(&entry.msg.topic, false)?;
        if !identity.permissions.subscribe.allowed(&target, None)
            || entry.msg.payload.len().saturating_add(25) > cfg.max_payload
        {
            return Err(denied());
        }
    }
    Ok(())
}

#[cfg(test)]
mod policy_tests {
    use super::*;

    #[test]
    fn a_resume_rechecks_current_acl_before_emitting_cached_data() {
        let cfg = Config::default();
        let options = MqttOptions {
            host: "localhost".into(),
            port: 0,
            tls: None,
            ack_wait: Duration::from_secs(1),
            max_pending: 2,
            reject_qos2: false,
            downgrade_qos2: false,
        };
        let mut saved = Saved::default();
        saved.set_filter("allowed/#".into(), 1).unwrap();
        saved
            .queue(
                Message {
                    topic: "allowed/now-private".into(),
                    payload: Bytes::from_static(b"previously subscribed"),
                    qos: 1,
                    retain: false,
                },
                Some("allowed/#".into()),
            )
            .unwrap();
        assert!(validate_resume(&cfg, &Principal::default(), &options, &saved).is_ok());
        let rules = nats_conf::parse(r#"perms { sub { deny: ["allowed.now-private"] } }"#).unwrap();
        let identity = Principal {
            permissions: crate::auth::Permissions::parse(&rules["perms"]).unwrap(),
            ..Principal::default()
        };
        assert!(validate_resume(&cfg, &identity, &options, &saved).is_err());
    }

    #[test]
    fn persistent_spool_is_disabled_when_subject_flow_is_remapped() {
        let mut cfg = Config::default();
        assert!(durable_policy(&cfg));
        cfg.accounts
            .entry(crate::auth::DEFAULT_ACCOUNT.into())
            .or_default()
            .mappings
            .push(("incoming.*".into(), "archived.*".into()));
        assert!(!durable_policy(&cfg));
    }
}

impl Connection {
    fn next_retry(&self) -> Option<Instant> {
        match &self.persistent {
            Some(p) => p.deadlines.values().min().copied(),
            None => self.flow.next_retry(),
        }
    }

    fn live(&self, state: &State) -> io::Result<()> {
        state.own(&self.owner, self.id)?;
        let broker = self.shared.lock().unwrap();
        if !broker.clients.contains_key(&self.id)
            || self.persistent.is_some() && !durable_policy(&broker.cfg)
        {
            return Err(closed());
        }
        Ok(())
    }

    async fn retry(&mut self) -> io::Result<Vec<Bytes>> {
        let now = Instant::now();
        let Some(p) = &self.persistent else {
            return Ok(self.flow.retry(now));
        };
        let mut state = self.state.lock().await;
        self.live(&state)?;
        let items = state.durable.edit(|records| {
            records
                .get_mut(&self.owner)?
                .drive(self.settings.max_pending, &p.deadlines, now)
        })?;
        let p = self.persistent.as_mut().ok_or_else(invalid)?;
        for (id, _) in &items {
            p.deadlines
                .insert(*id, Instant::now() + self.settings.ack_wait);
        }
        if items.len() == SEND_BATCH {
            p.wake.notify_one();
        }
        Ok(items.into_iter().map(|(_, data)| data).collect())
    }

    async fn receive_ack(&mut self, kind: u8, id: u16) -> io::Result<Option<Bytes>> {
        if self.persistent.is_none() {
            return self.flow.received(kind, id);
        }
        let mut state = self.state.lock().await;
        self.live(&state)?;
        let action = state
            .durable
            .edit(|records| records.get_mut(&self.owner)?.acknowledge(kind, id))?;
        let p = self.persistent.as_mut().ok_or_else(invalid)?;
        Ok(match action {
            Reply::PubRel => {
                p.deadlines
                    .insert(id, Instant::now() + self.settings.ack_wait);
                Some(mqtt::ack(0x62, id))
            }
            Reply::Complete => {
                p.deadlines.remove(&id);
                p.wake.notify_one();
                None
            }
            Reply::Ignore => None,
        })
    }

    async fn stage(&mut self, msg: Publish) -> io::Result<Bytes> {
        self.check_publish(&msg)?;
        if self.persistent.is_none() {
            return self.flow.stage(msg);
        }
        let id = msg.pkid;
        if id == 0 || msg.qos != QoS::ExactlyOnce {
            return Err(invalid());
        }
        let mut state = self.state.lock().await;
        self.live(&state)?;
        let b = self.shared.lock().unwrap();
        let cap = b.cfg.max_pending;
        let c = b.clients.get(&self.id).ok_or_else(closed)?;
        if !c
            .identity
            .permissions
            .publish
            .allowed(&mqtt::subject(&msg.topic, false)?, None)
        {
            return Err(denied());
        }
        state.durable.edit(|records| {
            let message = Message::from_publish(&msg);
            records
                .get_mut(&self.owner)?
                .stage(id, message, self.settings.max_pending, cap)
        })?;
        Ok(mqtt::ack(0x50, id))
    }

    async fn release(&mut self, id: u16) -> io::Result<()> {
        use mqtt::decision::{inbound_qos2_step, DELIVER_AND_COMP};
        if self.persistent.is_none() {
            if let Some(msg) = self.flow.release(id) {
                self.publish(msg, None).await?;
            }
            return Ok(());
        }
        let staged = {
            let state = self.state.lock().await;
            self.live(&state)?;
            let record = state.durable.view()?.get(&self.owner).ok_or_else(closed)?;
            record.incoming.get(&id).cloned()
        };
        if inbound_qos2_step(staged.is_some(), true) == DELIVER_AND_COMP {
            let msg = staged.ok_or_else(invalid)?.publish(id, false)?;
            self.publish(msg, Some(id)).await?;
        }
        Ok(())
    }

    async fn packet(&mut self, packet: Packet) -> io::Result<Vec<Bytes>> {
        let result = match packet {
            Packet::PingReq => Some(Bytes::from_static(&[0xd0, 0])),
            Packet::Publish(p) => {
                let id = p.pkid;
                match p.qos {
                    QoS::ExactlyOnce => {
                        if self.settings.reject_qos2 {
                            return Err(invalid());
                        }
                        Some(self.stage(p).await?)
                    }
                    qos => {
                        self.publish(p, None).await?;
                        (qos == QoS::AtLeastOnce).then(|| mqtt::ack(0x40, id))
                    }
                }
            }
            Packet::PubRel(rel) => {
                self.release(rel.pkid).await?;
                Some(mqtt::ack(0x70, rel.pkid))
            }
            Packet::PubAck(ack) => self.receive_ack(0x40, ack.pkid).await?,
            Packet::PubRec(rec) => self.receive_ack(0x50, rec.pkid).await?,
            Packet::PubComp(comp) => self.receive_ack(0x70, comp.pkid).await?,
            Packet::Subscribe(sub) => return self.subscribe(sub.pkid, sub.filters).await,
            Packet::Unsubscribe(unsub) => {
                self.unsubscribe(unsub.topics).await?;
                Some(mqtt::ack(0xb0, unsub.pkid))
            }
            _ => return Err(invalid()),
        };
        Ok(result.into_iter().collect())
    }

    async fn unsubscribe(&mut self, filters: Vec<String>) -> io::Result<()> {
        let mut state = self.state.lock().await;
        self.live(&state)?;
        let mut broker = self.shared.lock().unwrap();
        for filter in &filters {
            if let Some(sub) = self.subscriptions.remove(filter) {
                for (sid, _) in sub.entries {
                    if !broker.handle(self.id, Command::Unsub { sid, max: None }) {
                        return Err(closed());
                    }
                }
            }
        }
        if let Some(p) = &self.persistent {
            state.durable.edit(|records| {
                let saved = records.get_mut(&self.owner)?;
                for f in filters {
                    saved.filters.remove(&f);
                }
                // Already transmitted messages keep completing their ACK
                // exchange. An unsent message now outside all subscription
                // filters should not be introduced after UNSUBACK.
                saved.outgoing.retain(|d| {
                    d.in_flight()
                        || match &d.source_filter {
                            Some(f) => saved.filters.contains_key(f),
                            None => mqtt::subject(&d.msg.topic, false)
                                .is_ok_and(|s| saved.filters.keys().any(|f| filter_matches(f, &s))),
                        }
                });
                Ok(())
            })?;
            p.wake.notify_one();
        }
        Ok(())
    }

    fn check_publish(&self, p: &Publish) -> io::Result<String> {
        let target = mqtt::subject(&p.topic, false)?;
        let broker = self.shared.lock().unwrap();
        let c = broker.clients.get(&self.id).ok_or_else(closed)?;
        if !subject::valid(&target, true)
            || !c.identity.permissions.publish.allowed(&target, None)
            || p.payload.len().saturating_add(25) > broker.cfg.max_payload
        {
            return Err(denied());
        }
        Ok(target)
    }

    async fn publish(&mut self, p: Publish, release: Option<u16>) -> io::Result<()> {
        let target = self.check_publish(&p)?;
        let mut state = self.state.lock().await;
        state.own(&self.owner, self.id)?;
        let publication = Publication {
            subject: target.clone(),
            reply: None,
            headers: format!("NATS/1.0\r\nNmqtt-Pub:{}\r\n\r\n", p.qos as u8).into(),
            payload: p.payload.clone(),
        };
        {
            let mut broker = self.shared.lock().unwrap();
            let source = broker.clients.get(&self.id).ok_or_else(closed)?;
            if publication.size() > broker.cfg.max_payload
                || !source.identity.permissions.publish.allowed(&target, None)
            {
                return Err(denied());
            }
            if self.persistent.is_some() && !durable_policy(&broker.cfg) {
                return Err(denied());
            }
            if p.qos != QoS::AtMostOnce
                && durable_policy(&broker.cfg)
                && (release.is_some() || state.durable.view()?.accounts.contains_key(&self.account))
            {
                let cfg = &broker.cfg;
                let queued = state.durable.edit(|records| {
                    if let Some(id) = release {
                        records
                            .get_mut(&self.owner)?
                            .incoming
                            .remove(&id)
                            .ok_or_else(invalid)?;
                    }
                    let mut queued = Vec::new();
                    if let Some(sessions) = records.accounts.get_mut(&self.account) {
                        for (client_id, saved) in sessions.iter_mut() {
                            if saved.token_protected
                                != cfg.auth_for(AuthListener::Mqtt).token.is_some()
                                || saved.authority != cfg.authority_for(AuthListener::Mqtt)
                            {
                                continue;
                            }
                            let Some(principal) =
                                stored_principal(cfg, &self.account, &saved.principal)
                            else {
                                continue;
                            };
                            if !principal.permissions.subscribe.allowed(&target, None) {
                                continue;
                            }
                            let matched: Vec<_> = saved
                                .filters
                                .iter()
                                .filter_map(|(filter, &qos)| {
                                    let patterns = mqtt::patterns(filter).ok()?;
                                    (qos > 0
                                        && permitted_filter(cfg, &principal, &patterns)
                                        && filter_accepts(filter, &target, &patterns))
                                    .then(|| (filter.clone(), qos))
                                })
                                .collect();
                            if !matched.is_empty() {
                                queued.push(client_id.clone());
                            }
                            for (filter, qos) in matched {
                                let mut message = Message::from_publish(&p);
                                message.qos = qos.min(message.qos);
                                message.retain = false; // retain only on a retained replay
                                saved.queue(message, Some(filter))?;
                            }
                        }
                    }
                    Ok(queued)
                })?;
                for id in queued {
                    if let Some(active) = state.live.get(&(self.account.clone(), id)) {
                        active.notify.notify_one();
                    }
                }
            }
            if !broker.handle(self.id, Command::Pub(publication)) {
                return Err(closed());
            }
        }
        if p.retain {
            state
                .retained
                .update(Record {
                    account: self.account.clone(),
                    subject: target,
                    payload: p.payload,
                    qos: p.qos as u8,
                })
                .await?;
        }
        Ok(())
    }

    async fn subscribe(
        &mut self,
        packet_id: u16,
        filters: Vec<mqtt::SubscribeFilter>,
    ) -> io::Result<Vec<Bytes>> {
        let mut state = self.state.lock().await;
        self.live(&state)?;
        let mut broker = self.shared.lock().unwrap();
        let mut codes = Vec::new();
        let mut replay = BTreeMap::new();
        let mut saved_filters = Vec::new();
        for f in filters {
            let qos = if self.settings.downgrade_qos2 && f.qos == QoS::ExactlyOnce {
                1
            } else {
                f.qos as u8
            };
            let Ok(patterns) = mqtt::patterns(&f.path) else {
                codes.push(0x80);
                continue;
            };
            let c = broker.clients.get(&self.id).ok_or_else(closed)?;
            let new = !self.subscriptions.contains_key(&f.path);
            if (new
                && broker.cfg.max_subs > 0
                && c.subs.len() + patterns.len() > broker.cfg.max_subs)
                || !permitted_filter(&broker.cfg, &c.identity, &patterns)
            {
                codes.push(0x80);
                continue;
            }
            if new {
                let entries = install(&mut broker, self.id, &mut self.serial, patterns)?;
                self.subscriptions
                    .insert(f.path.clone(), Subscription::new(&f.path, entries, qos));
            }
            let sub = self.subscriptions.get_mut(&f.path).ok_or_else(invalid)?;
            sub.qos = qos;
            codes.push(qos);
            saved_filters.push((f.path, qos));
            let c = broker.clients.get(&self.id).ok_or_else(closed)?;
            for record in state.retained.account(&self.account) {
                if sub.accepts(&record.subject)
                    && !c
                        .identity
                        .permissions
                        .subscribe
                        .denied(&record.subject, None)
                {
                    replay
                        .entry(&record.subject)
                        .and_modify(|(_, old): &mut (&Record, u8)| *old = (*old).max(qos))
                        .or_insert((record, qos));
                }
            }
        }
        let limit = broker.cfg.max_pending;
        drop(broker);
        let mut frames = vec![mqtt::suback(packet_id, &codes)?];
        let mut size = 0usize;
        let mut retained = Vec::new();
        for (_, (record, qos)) in replay {
            let name = mqtt::topic(&record.subject)?;
            let qos = qos.min(record.qos);
            size = size.saturating_add(name.len() + record.payload.len() + 8);
            if size > limit {
                return Err(invalid());
            }
            if qos > 0 && self.persistent.is_some() {
                retained.push(Message {
                    topic: name,
                    payload: record.payload.clone(),
                    qos,
                    retain: true,
                });
            } else {
                frames.push(self.flow.deliver(name, record.payload.clone(), qos, true)?);
            }
        }
        if let Some(p) = &self.persistent {
            state.durable.edit(|records| {
                let saved = records.get_mut(&self.owner)?;
                for (name, qos) in saved_filters {
                    saved.set_filter(name, qos)?;
                }
                for msg in retained {
                    saved.queue(msg, None)?;
                }
                Ok(())
            })?;
            p.wake.notify_one();
        }
        Ok(frames)
    }

    fn delivery(&mut self, bytes: Bytes) -> io::Result<Option<Bytes>> {
        let (subject, sid, qos, payload) = decode_delivery(bytes)?;
        let Some(sub) = self
            .subscriptions
            .values()
            .find(|s| s.entries.iter().any(|(id, _)| *id == sid))
        else {
            // A queued publication may race a clean unsubscribe.
            return Ok(None);
        };
        if !sub.accepts(&subject) {
            return Ok(None);
        }
        let qos = sub.qos.min(qos);
        if qos > 0 && self.persistent.is_some() {
            // This local QoS 1/2 publication was put in the session outbox
            // before broker dispatch. Its transient copy is not a second
            // delivery path. QoS 0 still uses the native subscription.
            return Ok(None);
        }
        let Ok(topic) = mqtt::topic(&subject) else {
            return Ok(None);
        };
        Ok(Some(self.flow.deliver(topic, payload, qos, false)?))
    }
}

fn install(
    b: &mut Broker,
    id: u64,
    serial: &mut u64,
    patterns: Vec<String>,
) -> io::Result<Vec<(String, String)>> {
    let mut entries = Vec::new();
    for pattern in patterns {
        *serial = serial.checked_add(1).ok_or_else(invalid)?;
        let sid = serial.to_string();
        if !b.handle(
            id,
            Command::Sub {
                pattern: pattern.clone(),
                queue: None,
                sid: sid.clone(),
            },
        ) || !b
            .clients
            .get(&id)
            .is_some_and(|c| c.subs.contains_key(&sid))
        {
            return Err(denied());
        }
        entries.push((sid, pattern));
    }
    Ok(entries)
}

// Broker Client::send queues exactly one encoded MSG/HMSG per delivery.
fn decode_delivery(bytes: Bytes) -> io::Result<(String, String, u8, Bytes)> {
    let end = bytes
        .windows(2)
        .position(|x| x == b"\r\n")
        .ok_or_else(invalid)?;
    let fields: Vec<_> = std::str::from_utf8(&bytes[..end])
        .map_err(|_| invalid())?
        .split_ascii_whitespace()
        .collect();
    let has_header = match fields.first() {
        Some(&"MSG") if (4..=5).contains(&fields.len()) => false,
        Some(&"HMSG") if (5..=6).contains(&fields.len()) => true,
        _ => return Err(invalid()),
    };
    let total = fields[fields.len() - 1]
        .parse::<usize>()
        .map_err(|_| invalid())?;
    let hlen = if has_header {
        fields[fields.len() - 2]
            .parse::<usize>()
            .map_err(|_| invalid())?
    } else {
        0
    };
    if hlen > total || bytes.len() != total.saturating_add(end + 4) || !bytes.ends_with(b"\r\n") {
        return Err(invalid());
    }
    let start = end + 2;
    let qos = bytes[start..start + hlen]
        .split(|&b| b == b'\n')
        .find_map(|line| line.strip_prefix(b"Nmqtt-Pub:").and_then(|v| v.first()))
        .filter(|&&v| (b'0'..=b'2').contains(&v))
        .map_or(0, |&v| v - b'0');
    Ok((
        fields[1].to_owned(),
        fields[2].to_owned(),
        qos,
        bytes.slice(start + hlen..start + total),
    ))
}
