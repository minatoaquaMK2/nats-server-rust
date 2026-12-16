//! Standalone MQTT 3.1.1 clean-session adapter. Both protocol directions use
//! the same authenticated Broker as native clients. No socket back-channel,
//! privileged internal user or second MQTT server is involved.
use crate::{
    broker::{Broker, Client},
    config::Config,
    proto::{Command, Connect, Publication},
    subject,
    transport_config::MqttOptions,
    Session, Shared,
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
    sync::{mpsc, Mutex},
    time::{self, timeout, Instant},
};

#[path = "mqtt_store.rs"]
mod store;
use store::{Record, Store};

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
    // RAM session ownership is scoped by authenticated NATS account.
    sessions: BTreeMap<(String, String), u64>,
    retained: Store,
}

impl Listener {
    pub async fn bind(cfg: &Config) -> io::Result<Option<Self>> {
        let Some(settings) = &cfg.transports.mqtt else {
            return Ok(None);
        };
        cfg.transports
            .validate_mqtt(cfg.jetstream, cfg.cluster.is_some() || cfg.leaf.is_some())
            .map_err(|msg| io::Error::new(io::ErrorKind::InvalidInput, msg))?;
        if !cfg.headers {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "MQTT requires NATS headers for QoS metadata",
            ));
        }
        crate::storage_guard::validate(&cfg.store_dir)?;
        let retained = Store::open(&cfg.store_dir, cfg.max_payload)?;
        let socket = TcpListener::bind((settings.host.as_str(), settings.port)).await?;
        Ok(Some(Self {
            socket,
            state: Arc::new(Mutex::new(State {
                sessions: BTreeMap::new(),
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
    let stop = client.stop.clone();
    let (id, _) = shared.lock().unwrap().register(client).ok_or_else(closed)?;
    let _guard = Session {
        shared: shared.clone(),
        id,
    };
    let mut io: BoxIo = match &settings.tls {
        Some(tls) => tls.wrap(stream).await?,
        None => Box::new(stream),
    };
    let mut decoder = Decoder::new(cfg.max_payload);
    let Packet::Connect(mut hello) = timeout(cfg.auth_timeout, decoder.next(&mut io)).await??
    else {
        return Err(invalid());
    };
    // No false success for a different protocol or a non-clean persistent session.
    if hello.protocol != Protocol::V4 || !hello.clean_session {
        let reason = if hello.protocol != Protocol::V4 { 1 } else { 2 };
        return write(&mut io, cfg.timeout, &[0x20, 2, 0, reason]).await;
    }
    let client_id = if hello.client_id.is_empty() {
        format!("auto-{id}")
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
    let auth = cfg.auth.clone();
    let (identity, opts) =
        tokio::task::spawn_blocking(move || (auth.authenticate(&opts, ""), opts)).await?;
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
    let code = {
        let mut state = state.lock().await;
        let mut broker = shared.lock().unwrap();
        if !broker.engines.contains_key(&account) {
            3
        } else if !broker.connect(id, opts, Some(identity), &cfg) {
            5
        } else {
            if let Some(old) = state.sessions.insert(owner.clone(), id) {
                if let Some(c) = broker.clients.get(&old) {
                    c.stop.notify_one();
                }
                broker.remove(old);
            }
            0
        }
    };
    if code != 0 {
        return write(&mut io, cfg.timeout, &[0x20, 2, 0, code]).await;
    }
    let keep =
        (hello.keep_alive != 0).then(|| Duration::from_millis(1500 * u64::from(hello.keep_alive)));
    let mut connection = Connection {
        id,
        account,
        shared,
        state: state.clone(),
        flow: Flow::new(settings.max_pending, cfg.max_pending, settings.ack_wait),
        settings,
        subscriptions: BTreeMap::new(),
        serial: 0,
    };
    let result = async {
        write(&mut io, cfg.timeout, &[0x20, 2, 0, 0]).await?;
        let mut expires = keep.map(|d| Instant::now() + d);
        loop {
            let frames = tokio::select! {
                _=stop.notified() => return Err(closed()),
                _=wait(expires) => return Err(io::ErrorKind::TimedOut.into()),
                _=wait(connection.flow.next_retry()) => connection.flow.retry(Instant::now()),
                next=decoder.next(&mut io) => {
                    expires = keep.map(|d|Instant::now()+d);
                    match next? {
                        Packet::Disconnect => return Ok(()),
                        packet => connection.packet(packet).await?,
                    }
                }
                bytes=rx.recv() => {
                    let bytes=bytes.ok_or_else(closed)?;
                    pending.fetch_sub(bytes.len(),Ordering::Relaxed);
                    connection.delivery(bytes)?.into_iter().collect()
                }
            };
            for frame in frames {
                write(&mut io, cfg.timeout, &frame).await?;
            }
        }
    }
    .await;
    if result.is_err() {
        if let Some(will) = will {
            let _ = connection.publish(will).await;
        }
    }
    {
        let mut state = state.lock().await;
        if state.sessions.get(&owner) == Some(&id) {
            state.sessions.remove(&owner);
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
    shared: Shared,
    state: Arc<Mutex<State>>,
    flow: Flow,
    settings: MqttOptions,
    subscriptions: BTreeMap<String, Subscription>,
    serial: u64,
}

impl Connection {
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
                        self.check_publish(&p)?;
                        Some(self.flow.stage(p)?)
                    }
                    qos => {
                        self.publish(p).await?;
                        (qos == QoS::AtLeastOnce).then(|| mqtt::ack(0x40, id))
                    }
                }
            }
            Packet::PubRel(rel) => {
                if let Some(p) = self.flow.release(rel.pkid) {
                    self.publish(p).await?;
                }
                Some(mqtt::ack(0x70, rel.pkid))
            }
            Packet::PubAck(ack) => self.flow.received(0x40, ack.pkid)?,
            Packet::PubRec(rec) => self.flow.received(0x50, rec.pkid)?,
            Packet::PubComp(comp) => self.flow.received(0x70, comp.pkid)?,
            Packet::Subscribe(sub) => return self.subscribe(sub.pkid, sub.filters).await,
            Packet::Unsubscribe(unsub) => {
                let mut broker = self.shared.lock().unwrap();
                for filter in unsub.topics {
                    if let Some(sub) = self.subscriptions.remove(&filter) {
                        for (sid, _) in sub.entries {
                            if !broker.handle(self.id, Command::Unsub { sid, max: None }) {
                                return Err(closed());
                            }
                        }
                    }
                }
                Some(mqtt::ack(0xb0, unsub.pkid))
            }
            _ => return Err(invalid()),
        };
        Ok(result.into_iter().collect())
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

    async fn publish(&mut self, p: Publish) -> io::Result<()> {
        let target = self.check_publish(&p)?;
        // Serialize a retained update with subscription snapshots; never hold
        // the broker lock while flushing the local retained store to disk.
        let mut state = if p.retain {
            Some(self.state.lock().await)
        } else {
            None
        };
        let publication = Publication {
            subject: target.clone(),
            reply: None,
            headers: format!("NATS/1.0\r\nNmqtt-Pub:{}\r\n\r\n", p.qos as u8).into(),
            payload: p.payload.clone(),
        };
        {
            let mut broker = self.shared.lock().unwrap();
            if publication.size() > broker.cfg.max_payload
                || !broker.handle(self.id, Command::Pub(publication))
            {
                return Err(closed());
            }
        }
        if let Some(s) = &mut state {
            s.retained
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
        let state = self.state.lock().await;
        let mut broker = self.shared.lock().unwrap();
        let mut codes = Vec::new();
        let mut replay = BTreeMap::new();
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
                || patterns.iter().any(|p| {
                    !subject::valid(p, false)
                        || (broker.cfg.max_tokens > 0
                            && p.split('.').count() > broker.cfg.max_tokens)
                        || !c.identity.permissions.subscribe.allowed(p, None)
                })
            {
                codes.push(0x80);
                continue;
            }
            if new {
                let entries = install(&mut broker, self.id, &mut self.serial, patterns)?;
                let reserved = f.path.starts_with(['+', '#']);
                self.subscriptions.insert(
                    f.path.clone(),
                    Subscription {
                        entries,
                        qos,
                        reserved,
                    },
                );
            }
            let sub = self.subscriptions.get_mut(&f.path).ok_or_else(invalid)?;
            sub.qos = qos;
            codes.push(qos);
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
        for (_, (record, qos)) in replay {
            let frame = self.flow.deliver(
                mqtt::topic(&record.subject)?,
                record.payload.clone(),
                qos.min(record.qos),
                true,
            )?;
            size = size.saturating_add(frame.len());
            if size > limit {
                return Err(invalid());
            }
            frames.push(frame);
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
        let Ok(topic) = mqtt::topic(&subject) else {
            return Ok(None);
        };
        Ok(Some(self.flow.deliver(
            topic,
            payload,
            sub.qos.min(qos),
            false,
        )?))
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
