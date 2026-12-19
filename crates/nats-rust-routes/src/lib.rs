//! Native NATS loopback routes and explicitly provisioned private TLS routes.
use bytes::Bytes;
use rand::Rng;
use std::net::SocketAddr;
mod control;
#[cfg(feature = "private-routes")]
mod private;
pub use control::{
    ControlChannel, ControlMember, ControlPacket, ControlPeer, ControlPins, ControlSigner,
};
#[cfg(feature = "private-routes")]
pub use private::PrivateRoutes;
mod dial_report;
use dial_report::DialAttempt;
pub use dial_report::{DialReportPolicy, DialReporter};
mod gateway;
mod leaf;
mod mesh;
mod options;
mod pool;
pub use options::RouteOptions;
use pool::Lane;
mod wire;
pub use gateway::GatewayConfig;
pub use leaf::LeafConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    Route,
    Leaf,
    Gateway,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    pub server_id: String,
    pub server_name: String,
    pub cluster_name: String,
    pub listen: SocketAddr,
    pub seeds: Vec<SocketAddr>,
    pub max_payload: usize,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Publication {
    pub account: String,
    pub subject: String,
    pub reply: Option<String>,
    pub headers: Bytes,
    pub payload: Bytes,
    /// Queue groups selected by the origin server; never fan in to other queues.
    pub queues: Vec<String>,
}

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashMap},
    io,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::{Duration, Instant, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch, Notify},
    time::{sleep, timeout},
};
use wire::{bad, Frame, Interest};

const HANDSHAKE: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_millis(300);
const KEEPALIVE: Duration = Duration::from_secs(30);

impl Default for Publication {
    fn default() -> Self {
        Self {
            account: "$G".into(),
            subject: String::new(),
            reply: None,
            headers: Bytes::new(),
            payload: Bytes::new(),
            queues: Vec::new(),
        }
    }
}

struct Peer {
    control: Option<Arc<control::Session>>,
    lane: Lane,
    id: String,
    gateway: String,
    reply_map: HashMap<String, Instant>,
    client_urls: Vec<String>,
    generation: u64,
    start: SystemTime,
    last_activity: Cell<SystemTime>,
    in_msgs: u64,
    in_bytes: u64,
    out_msgs: Cell<u64>,
    out_bytes: Cell<u64>,
    name: String,
    addr: SocketAddr,
    dialed: bool,
    configured: bool,
    tx: mpsc::Sender<Bytes>,
    pending: Arc<AtomicUsize>,
    limit: usize,
    cancel: Arc<Notify>,
    interests: BTreeMap<Interest, usize>,
}

impl Peer {
    fn send(&self, frame: Bytes) -> bool {
        let size = frame.len();
        let queued = self.pending.fetch_add(size, Ordering::Relaxed);
        if queued.saturating_add(size) > self.limit || self.tx.try_send(frame).is_err() {
            self.pending.fetch_sub(size, Ordering::Relaxed);
            // Reconnect with an unambiguous full interest snapshot instead of
            // dropping an RS+ or RS- and leaving remote interest permanently stale.
            self.cancel.notify_one();
            return false;
        }
        self.last_activity.set(SystemTime::now());
        true
    }
}

#[derive(Default)]
struct State {
    cluster_name: String,
    dynamic: bool,
    advertised: bool,
    generation: u64,
    local: BTreeMap<Interest, usize>,
    recent: BTreeMap<Interest, Instant>,
    peers: BTreeMap<String, Peer>,
    pending_routes: BTreeMap<String, SocketAddr>,
    stopped: bool,
}

struct Inner {
    control: Option<control::Plane>,
    implicit_dials: tokio::sync::Semaphore,
    options: RouteOptions,
    dial_reporter: Option<Arc<DialReporter>>,
    stop: watch::Receiver<bool>,
    gateway_remote: Option<String>,
    local_client: Option<String>,
    changes: watch::Sender<u64>,
    protocol: Protocol,
    config: ServerConfig,
    state: Mutex<State>,
    inbound: mpsc::UnboundedSender<Publication>,
}

impl Inner {
    fn changed(&self) {
        if self.protocol == Protocol::Route {
            self.changes
                .send_modify(|value| *value = value.wrapping_add(1));
        }
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("route state poisoned")
    }
}

struct Handle {
    inner: Arc<Inner>,
    stop: watch::Sender<bool>,
}

impl Handle {
    fn stop(&self) {
        let mut state = self.inner.state();
        state.stopped = true;
        state.peers.clear();
        self.inner.changed();
        self.stop.send_replace(true);
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Clones share the same listener. Dropping every handle or calling shutdown()
/// closes the listener and cancels pending handshakes and reconnect attempts.
#[derive(Clone)]
pub struct Routes(Arc<Handle>);

// Consumed by bind. A prebound listener must never fall back to a new bind.
enum ListenerMode {
    Disabled,
    Bind,
    Prebound(std::net::TcpListener),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerInfo {
    pub account: Option<String>,
    pub gateway: String,
    pub rid: u64,
    pub start: SystemTime,
    pub last_activity: SystemTime,
    pub in_msgs: u64,
    pub in_bytes: u64,
    pub out_msgs: u64,
    pub out_bytes: u64,
    pub server_id: String,
    pub server_name: String,
    pub addr: SocketAddr,
    pub dialed: bool,
    pub configured: bool,
    pub subscriptions: usize,
    pub pending_bytes: usize,
}

impl Routes {
    /// Trusted loopback only. No route-level TLS or authentication. Configured
    /// seeds can announce additional, same-IP unprivileged route endpoints.
    pub async fn start(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
    ) -> io::Result<Self> {
        Self::bind(
            config,
            inbound,
            Protocol::Route,
            ListenerMode::Bind,
            None,
            None,
            (RouteOptions::default(), None, None),
        )
        .await
    }

    pub async fn start_advertised(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        client_addr: SocketAddr,
    ) -> io::Result<Self> {
        Self::start_with_options(config, inbound, client_addr, RouteOptions::default()).await
    }

    pub async fn start_with_options(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        client_addr: SocketAddr,
        options: RouteOptions,
    ) -> io::Result<Self> {
        Self::start_with_reports(config, inbound, client_addr, options, None).await
    }

    pub async fn start_with_reports(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        mut client_addr: SocketAddr,
        options: RouteOptions,
        report: Option<Arc<DialReporter>>,
    ) -> io::Result<Self> {
        options.validate()?;
        if options.pool_size.is_some() && config.seeds.len() > 1 {
            return Err(bad("explicit pool requires at most one seed"));
        }
        if let Some(mut endpoint) = options.client_advertise {
            if endpoint.port() == 0 {
                endpoint.set_port(client_addr.port());
            }
            client_addr = endpoint;
        }
        if client_addr.ip().is_unspecified() {
            client_addr.set_ip(config.listen.ip());
        }
        let url =
            (!options.no_advertise && client_addr.ip().is_loopback() && client_addr.port() != 0)
                .then(|| client_addr.to_string());
        Self::bind(
            config,
            inbound,
            Protocol::Route,
            ListenerMode::Bind,
            url,
            None,
            (options, report, None),
        )
        .await
    }

    pub fn changes(&self) -> watch::Receiver<u64> {
        self.0.inner.changes.subscribe()
    }

    pub fn cluster_name(&self) -> String {
        self.0.inner.state().cluster_name.clone()
    }
    /// Initial INFO omits connect_urls until a routable peer advertises a
    /// client URL. Once published, removing a peer must update existing clients.
    pub fn client_connect_urls(&self) -> Vec<String> {
        if !self.0.inner.state().advertised {
            return vec![];
        }
        self.connect_urls()
    }

    pub fn connect_urls(&self) -> Vec<String> {
        let inner = &self.0.inner;
        let state = inner.state();
        if inner.options.no_advertise {
            return vec![];
        }
        let mut urls = inner.local_client.iter().cloned().collect::<Vec<_>>();
        for peer in state.peers.values() {
            for endpoint in &peer.client_urls {
                if !urls.contains(endpoint) {
                    urls.push(endpoint.clone());
                }
            }
        }
        urls
    }

    /// Start one independent global-account leaf hub OR one remote spoke.
    /// The spoke has no listener, and never dials peer-advertised addresses.
    pub async fn start_leaf(
        config: LeafConfig,
        inbound: mpsc::UnboundedSender<Publication>,
    ) -> io::Result<Self> {
        Self::start_leaf_with_reports(config, inbound, None).await
    }

    pub async fn start_leaf_with_reports(
        config: LeafConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        report: Option<Arc<DialReporter>>,
    ) -> io::Result<Self> {
        if usize::from(config.listen.is_some()) + config.remotes.len() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "one leaf listener or remote required",
            ));
        }
        let listen_enabled = config.listen.is_some();
        let inner = ServerConfig {
            server_id: config.server_id,
            server_name: config.server_name,
            cluster_name: String::new(),
            listen: config
                .listen
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0))),
            seeds: config.remotes,
            max_payload: config.max_payload,
        };
        Self::bind(
            inner,
            inbound,
            Protocol::Leaf,
            if listen_enabled {
                ListenerMode::Bind
            } else {
                ListenerMode::Disabled
            },
            None,
            None,
            (RouteOptions::default(), report, None),
        )
        .await
    }

    /// Start one standalone pair of reciprocal global-account gateways.
    pub async fn start_gateway(
        config: GatewayConfig,
        inbound: mpsc::UnboundedSender<Publication>,
    ) -> io::Result<Self> {
        Self::start_gateway_with_reports(config, inbound, None).await
    }

    pub async fn start_gateway_with_reports(
        config: GatewayConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        report: Option<Arc<DialReporter>>,
    ) -> io::Result<Self> {
        if !wire::token(&config.name)
            || config.listen.port() != 0 && config.listen.port() < 1024
            || config.remote.as_ref().is_some_and(|(name, addr)| {
                !wire::token(name) || name == &config.name || addr.port() < 1024
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid gateway name or port",
            ));
        }
        let remote = config.remote.as_ref().map(|(name, _)| name.clone());
        let server = ServerConfig {
            server_id: config.server_id,
            server_name: config.server_name,
            cluster_name: config.name,
            listen: config.listen,
            seeds: config.remote.into_iter().map(|(_, addr)| addr).collect(),
            max_payload: config.max_payload,
        };
        Self::bind(
            server,
            inbound,
            Protocol::Gateway,
            ListenerMode::Bind,
            None,
            remote,
            (RouteOptions::default(), report, None),
        )
        .await
    }

    async fn bind(
        mut config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        protocol: Protocol,
        listen: ListenerMode,
        local_client: Option<String>,
        gateway_remote: Option<String>,
        (options, dial_reporter, control): (
            RouteOptions,
            Option<Arc<DialReporter>>,
            Option<control::Plane>,
        ),
    ) -> io::Result<Self> {
        let dynamic = protocol == Protocol::Route && config.cluster_name.is_empty();
        if dynamic {
            config.cluster_name = options::generated_name();
        }
        // Only a sealed TLS plane can authorize its three prechecked
        // addresses. No ordinary route or discovery path can construct one.
        let private = control.as_ref().is_some_and(control::Plane::private);
        if (!private
            && (!config.listen.ip().is_loopback()
                || config
                    .seeds
                    .iter()
                    .any(|s| !s.ip().is_loopback() || s.port() == 0)))
            || !wire::token(&config.server_id)
            || !wire::token(&config.server_name)
            || protocol == Protocol::Route && !wire::token(&config.cluster_name)
            || config.max_payload == 0
            || config.max_payload > i32::MAX as usize
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "routes require explicit loopback addresses, valid IDs, names and limits",
            ));
        }
        let listener = match listen {
            ListenerMode::Disabled => None,
            ListenerMode::Bind => {
                let tcp = TcpListener::bind(config.listen).await?;
                config.listen = tcp.local_addr()?;
                Some(tcp)
            }
            ListenerMode::Prebound(tcp) => {
                if protocol != Protocol::Route
                    || control.is_none()
                    || tcp.local_addr()? != config.listen
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "prebound listener does not match controlled route",
                    ));
                }
                tcp.set_nonblocking(true)?;
                Some(TcpListener::from_std(tcp)?)
            }
        };
        if config.seeds.contains(&config.listen) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "route to self"));
        }
        let (stop, rx) = watch::channel(false);
        let initial = State {
            cluster_name: config.cluster_name.clone(),
            dynamic,
            ..Default::default()
        };
        let inner = Arc::new(Inner {
            control,
            implicit_dials: tokio::sync::Semaphore::new(32),
            options,
            dial_reporter,
            stop: rx.clone(),
            gateway_remote,
            local_client,
            changes: watch::channel(0).0,
            protocol,
            config,
            state: Mutex::new(initial),
            inbound,
        });
        if let Some(listener) = listener {
            tokio::spawn(accept(listener, inner.clone(), rx.clone()));
        }
        for seed in inner.config.seeds.iter().copied().collect::<BTreeSet<_>>() {
            // Establish slot zero first: its greeting determines the number
            // of physical lanes or the negotiated single legacy connection.
            tokio::spawn(dial(
                seed,
                inner.clone(),
                rx.clone(),
                inner.options.listener_lane(),
            ));
        }
        Ok(Self(Arc::new(Handle { inner, stop })))
    }

    pub fn is_gateway(&self) -> bool {
        self.0.inner.protocol == Protocol::Gateway
    }
    pub fn is_leaf(&self) -> bool {
        self.0.inner.protocol == Protocol::Leaf
    }
    pub fn listener_addr(&self) -> Option<SocketAddr> {
        let addr = self.local_addr();
        (addr.port() != 0).then_some(addr)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.0.inner.config.listen
    }
    pub fn count(&self) -> usize {
        self.0.inner.state().peers.len()
    }
    pub fn shutdown(&self) {
        self.0.stop();
    }
    pub fn peers(&self) -> Vec<PeerInfo> {
        self.0
            .inner
            .state()
            .peers
            .values()
            .map(|p| PeerInfo {
                account: p.lane.account().map(str::to_owned),
                gateway: p.gateway.clone(),
                rid: p.generation,
                start: p.start,
                last_activity: p.last_activity.get(),
                in_msgs: p.in_msgs,
                in_bytes: p.in_bytes,
                out_msgs: p.out_msgs.get(),
                out_bytes: p.out_bytes.get(),
                server_id: p.id.clone(),
                server_name: p.name.clone(),
                addr: p.addr,
                dialed: p.dialed,
                configured: p.configured,
                subscriptions: p.interests.len(),
                pending_bytes: p.pending.load(Ordering::Relaxed),
            })
            .collect()
    }

    pub fn has_interest(&self, account: &str, subject: &str) -> bool {
        self.0.inner.state().peers.values().any(|peer| {
            peer.interests
                .keys()
                .any(|sub| sub.matches(account, subject))
        })
    }

    /// Record one local client subscription. Nonqueue duplicate filters are
    /// coalesced; queue groups advertise their absolute subscriber count.
    pub fn subscribe(&self, account: &str, subject: &str, queue: Option<&str>) {
        self.change(account, subject, queue, true)
    }
    pub fn unsubscribe(&self, account: &str, subject: &str, queue: Option<&str>) {
        self.change(account, subject, queue, false)
    }
    fn change(&self, account: &str, subject: &str, queue: Option<&str>, add: bool) {
        if (self.is_leaf() || self.is_gateway()) && account != "$G" {
            return;
        }
        let Ok(sub) = Interest::new(account, subject, queue) else {
            return;
        };
        let mut state = self.0.inner.state();
        if state.stopped {
            return;
        }
        let old = state.local.get(&sub).copied().unwrap_or(0);
        let new = if add {
            old.saturating_add(1)
        } else {
            old.saturating_sub(1)
        };
        if old == new {
            return;
        }
        if new == 0 {
            state.local.remove(&sub);
        } else {
            state.local.insert(sub.clone(), new);
        }
        if self.is_gateway() {
            if new == 0 {
                state.recent.remove(&sub);
            } else if add {
                state
                    .recent
                    .insert(sub.clone(), Instant::now() + gateway::REPLY_WINDOW);
            }
        }
        if old == 0 || new == 0 || sub.queue.is_some() && !self.is_gateway() {
            let frame = sub.encode(new, self.0.inner.protocol, false);
            for peer in state.peers.values() {
                if self.is_gateway() && peer.dialed {
                    continue;
                }
                if peer.lane.permits(account, &self.0.inner.options) {
                    if peer.lane.account().is_some() {
                        peer.send(sub.encode(new, self.0.inner.protocol, true));
                    } else {
                        peer.send(frame.clone());
                    }
                }
            }
        }
    }

    /// Route a local publication. Never call this with an inbound publication:
    /// a NATS route is a single hop, and queue selection is made at the origin.
    pub fn publish(&self, p: Publication) -> bool {
        self.publish_skipping(p, &[])
    }

    /// Omit groups already served locally. Use publish_weighted before
    /// committing to a local queue winner if peers can compete with locals.
    pub fn publish_skipping(&self, p: Publication, local_groups: &[String]) -> bool {
        self.select(p, local_groups, &HashMap::new()).0 != 0
    }

    /// Select local and remote queue members with the same per-member weight.
    /// The broker passes eligible local member counts (after permissions/echo
    /// filtering) and delivers locally for every group NOT in the returned set.
    /// A remote receives a single frame even if it wins multiple groups.
    pub fn publish_weighted(
        &self,
        p: Publication,
        local_counts: &HashMap<String, usize>,
    ) -> (bool, BTreeSet<String>) {
        let (sent, groups) = self.publish_counted(p, local_counts);
        (sent != 0, groups)
    }

    /// As publish_weighted, with the number of frames admitted to peer
    /// writers. Multiple subscriptions on one peer still count as one frame.
    pub fn publish_counted(
        &self,
        p: Publication,
        local_counts: &HashMap<String, usize>,
    ) -> (usize, BTreeSet<String>) {
        self.select(p, &[], local_counts)
    }

    fn select(
        &self,
        mut p: Publication,
        local_groups: &[String],
        local_counts: &HashMap<String, usize>,
    ) -> (usize, BTreeSet<String>) {
        let mut sent_groups = BTreeSet::new();
        if self.0.inner.control.is_some() && control::reserved(&p) {
            // No public publish, including a system-account wildcard or request,
            // can create an internal replication frame.
            return (0, sent_groups);
        }
        if p.payload.len().saturating_add(p.headers.len()) > self.0.inner.config.max_payload {
            return (0, sent_groups);
        }
        let state = self.0.inner.state();
        let mut selected: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        let mut groups: BTreeMap<&str, Vec<(&str, u64)>> = BTreeMap::new();
        if self.is_gateway() {
            if p.account != "$G"
                || gateway::reserved(&p.subject)
                || p.reply.as_deref().is_some_and(gateway::reserved)
            {
                return (0, sent_groups);
            }
            let now = Instant::now();
            let config = &self.0.inner.config;
            if let Some(reply) = p.reply.as_mut() {
                if state
                    .recent
                    .iter()
                    .any(|(sub, expires)| *expires > now && sub.matches(&p.account, reply))
                {
                    reply.insert_str(0, &gateway::prefix(&config.cluster_name, &config.server_id));
                }
            }
            // A recent mapped reply can beat the subscription update on
            // the opposite TCP stream. Return it using the gateway prefix.
            if let Some(incoming) = state.peers.values().find(|peer| {
                !peer.dialed
                    && peer
                        .reply_map
                        .get(&p.subject)
                        .is_some_and(|expires| *expires > now)
            }) {
                p.subject
                    .insert_str(0, &gateway::prefix(&incoming.gateway, &incoming.id));
                if let Some((key, _)) = state
                    .peers
                    .iter()
                    .find(|(_, out)| out.dialed && out.id == incoming.id)
                {
                    selected.entry(key).or_default();
                }
            }
        }
        for (id, peer) in &state.peers {
            if self.is_gateway() && !peer.dialed {
                continue;
            }
            for (sub, weight) in &peer.interests {
                if !sub.matches(&p.account, &p.subject) {
                    continue;
                }
                if let Some(q) = sub.queue.as_deref() {
                    if !local_groups.iter().any(|g| g == q) {
                        groups.entry(q).or_default().push((id, *weight as u64));
                    }
                } else {
                    selected.entry(id).or_default();
                }
            }
        }
        for (group, candidates) in groups {
            let remote = candidates.iter().map(|(_, w)| *w).sum::<u64>();
            let local = local_counts.get(group).copied().unwrap_or(0) as u64;
            // A leaf is a different delivery domain: a same-group queue
            // subscriber in this server's cluster wins before a leaf peer.
            if (self.is_leaf() || self.is_gateway()) && local > 0 {
                continue;
            }
            let position = rand::thread_rng().gen_range(0..remote.saturating_add(local));
            if let Some(id) = choose(&candidates, position) {
                selected.entry(id).or_default().push(group.into());
            }
        }
        let mut sent = 0;
        for (id, queues) in selected {
            let peer = &state.peers[id];
            if let Ok(frame) = wire::message(
                &p,
                &queues,
                self.0.inner.protocol,
                peer.lane.account().is_some(),
            ) {
                if peer.send(frame) {
                    peer.out_msgs.set(peer.out_msgs.get().saturating_add(1));
                    peer.out_bytes.set(
                        peer.out_bytes
                            .get()
                            .saturating_add((p.headers.len() + p.payload.len()) as u64),
                    );
                    sent += 1;
                    sent_groups.extend(queues);
                }
            }
        }
        (sent, sent_groups)
    }
}

// Remote candidates occupy the initial segment. The remaining positions
// select local members; the broker chooses an eligible one at delivery.
fn choose<'a>(candidates: &[(&'a str, u64)], mut position: u64) -> Option<&'a str> {
    for &(id, weight) in candidates {
        if position < weight {
            return Some(id);
        }
        position -= weight;
    }
    None
}

async fn stopped(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|v| *v).await;
}

async fn accept(listener: TcpListener, inner: Arc<Inner>, mut stop: watch::Receiver<bool>) {
    loop {
        tokio::select! {
            _ = stopped(&mut stop) => return,
            next = listener.accept() => match next {
                Ok((stream, addr)) if inner.control.as_ref().map_or_else(
                    || addr.ip().is_loopback(), |plane| plane.accepts(addr)) => {
                    let state = inner.clone();
                    let lane = inner.options.listener_lane();
                    let mut shutdown = stop.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            _ = stopped(&mut shutdown) => (),
                            _ = connection(stream,state,false,lane) => (),
                        }
                    });
                }
                Ok(_) => (),
                Err(_) => sleep(RETRY).await,
            }
        }
    }
}

async fn dial(addr: SocketAddr, inner: Arc<Inner>, mut stop: watch::Receiver<bool>, lane: Lane) {
    let run = async {
        let mut attempts = DialAttempt::default();
        loop {
            if let Ok(stream) = inner.timed_dial(addr, &mut attempts).await {
                let _ = connection(stream, inner.clone(), true, lane.clone()).await;
            }
            sleep(RETRY).await;
        }
    };
    tokio::select! { _ = stopped(&mut stop) => (), _ = run => () }
}

type Reader = BufReader<Box<dyn AsyncRead + Unpin + Send>>;
type Writer = Box<dyn AsyncWrite + Unpin + Send>;

fn plain_parts(stream: TcpStream) -> (Reader, Writer) {
    let (read, write) = stream.into_split();
    (BufReader::new(Box::new(read)), Box::new(write))
}

async fn handshake(
    reader: &mut Reader,
    writer: &mut Writer,
    inner: &Inner,
    dialed: bool,
    addr: SocketAddr,
    proposed: &Lane,
) -> io::Result<(
    String,
    String,
    Vec<String>,
    Option<mesh::Announcement>,
    Lane,
    usize,
)> {
    let protocol = inner.protocol;
    if protocol == Protocol::Leaf {
        let (id, name) = leaf::handshake(reader, writer, &inner.config, dialed).await?;
        return Ok((id, name, vec![], None, Lane::Legacy, 0));
    }
    writer
        .write_all(&inner.greeting(dialed, 0, proposed))
        .await?;
    writer.flush().await?;
    let mut connect_id = None;
    loop {
        match wire::read(reader, 0, protocol).await? {
            Frame::Connect(json) if !dialed && connect_id.is_none() => {
                connect_id = Some(inner.negotiate(&json, true)?);
            }
            Frame::Info(json) if dialed || connect_id.is_some() => {
                let lane = inner.options.resolve_lane(proposed, dialed, &json)?;
                let id = inner.negotiate(&json, false)?;
                if connect_id.as_ref().is_some_and(|name| *name != id) {
                    return Err(bad("CONNECT and INFO name mismatch"));
                }
                return Ok((
                    id,
                    json["server_name"].as_str().unwrap_or_default().into(),
                    wire::client_urls(&json),
                    mesh::Announcement::from_greeting(
                        &json,
                        addr,
                        inner.control.as_ref().is_some_and(control::Plane::private),
                    ),
                    lane,
                    json["route_pool_size"].as_u64().unwrap_or(0) as usize,
                ));
            }
            Frame::Ping => {
                writer.write_all(b"PONG\r\n").await?;
                writer.flush().await?;
            }
            Frame::Ok | Frame::Pong => (),
            _ => return Err(bad("unexpected route handshake")),
        }
    }
}

struct Link {
    lane: Lane,
    remote_size: usize,
    reader: Reader,
    writer: Writer,
    addr: SocketAddr,
    dialed: bool,
    id: String,
    name: String,
    client_urls: Vec<String>,
    gateway: String,
    reverse: Option<SocketAddr>,
    announcement: Option<mesh::Announcement>,
}

async fn prepare(
    stream: TcpStream,
    inner: &Inner,
    dialed: bool,
    expected: Option<(&str, &str)>,
    proposed: &Lane,
) -> io::Result<Link> {
    stream.set_nodelay(true)?;
    let addr = stream.peer_addr()?;
    #[cfg(feature = "private-routes")]
    let (mut reader, mut writer) = match inner.control.as_ref().and_then(control::Plane::tls) {
        Some(tls) => tls.split(stream, dialed).await?,
        None => plain_parts(stream),
    };
    #[cfg(not(feature = "private-routes"))]
    let (mut reader, mut writer) = plain_parts(stream);
    if inner.protocol == Protocol::Gateway {
        let expected_name = expected
            .map(|(name, _)| name)
            .or(inner.gateway_remote.as_deref());
        let peer = gateway::handshake(
            &mut reader,
            &mut writer,
            &inner.config,
            dialed,
            addr,
            expected_name,
            expected.map(|(_, id)| id),
        )
        .await?;
        let reverse = (!dialed && inner.gateway_remote.is_none()).then_some(peer.endpoint);
        Ok(Link {
            reader,
            writer,
            addr,
            dialed,
            lane: Lane::Legacy,
            remote_size: 0,
            id: peer.id,
            name: peer.name,
            gateway: peer.gateway,
            client_urls: vec![],
            reverse,
            announcement: None,
        })
    } else {
        let (id, name, client_urls, announcement, lane, remote_size) =
            handshake(&mut reader, &mut writer, inner, dialed, addr, proposed).await?;
        Ok(Link {
            reader,
            writer,
            addr,
            dialed,
            id,
            name,
            client_urls,
            gateway: String::new(),
            reverse: None,
            lane,
            remote_size,
            announcement,
        })
    }
}

async fn connection(
    stream: TcpStream,
    inner: Arc<Inner>,
    dialed: bool,
    proposed: Lane,
) -> io::Result<()> {
    let first = timeout(HANDSHAKE, prepare(stream, &inner, dialed, None, &proposed)).await??;
    let Some(addr) = first.reverse else {
        if dialed && matches!(first.lane, Lane::Shared { slot: 0, .. }) {
            return pooled_connection(first, inner).await;
        }
        return exchange(first, inner).await;
    };
    // No gossip or address fan-out. Tie the reciprocal socket to this single
    // verified peer and its lifetime. Verify both identity and gateway name
    // in the response before sending a single protocol byte.
    let expected = (first.gateway.clone(), first.id.clone());
    let callback = reverse_link(addr, inner.clone(), expected);
    tokio::select! {
        biased;
        ret=exchange(first,inner.clone())=>ret,
        ret=callback=>ret,
    }
}

/// A primary generation owns all secondary reconnect loops. If its peer
/// restarts, abort stale loops and renegotiate the expected lane count.
async fn pooled_connection(first: Link, inner: Arc<Inner>) -> io::Result<()> {
    let mut lanes = tokio::task::JoinSet::new();
    for lane in inner.options.lanes(first.remote_size).into_iter().skip(1) {
        let addr = first.addr;
        let id = first.id.clone();
        let width = first.remote_size;
        let inner = inner.clone();
        lanes.spawn(async move {
            let mut attempts = DialAttempt::default();
            loop {
                if let Ok(stream) = inner.timed_dial(addr, &mut attempts).await {
                    if let Ok(Ok(link)) =
                        timeout(HANDSHAKE, prepare(stream, &inner, true, None, &lane)).await
                    {
                        if link.id != id || link.remote_size != width || link.lane != lane {
                            break;
                        }
                        let _ = exchange(link, inner.clone()).await;
                    }
                }
                sleep(RETRY).await;
            }
        });
    }
    let result = exchange(first, inner).await;
    lanes.shutdown().await;
    result
}

async fn reverse_link(
    addr: SocketAddr,
    inner: Arc<Inner>,
    expected: (String, String),
) -> io::Result<()> {
    let mut attempts = DialAttempt::default();
    loop {
        if let Ok(stream) = inner.timed_dial(addr, &mut attempts).await {
            let reverse = timeout(
                HANDSHAKE,
                prepare(
                    stream,
                    &inner,
                    true,
                    Some((&expected.0, &expected.1)),
                    &Lane::Legacy,
                ),
            )
            .await??;
            exchange(reverse, inner.clone()).await?;
        }
        sleep(RETRY).await;
    }
}

struct Registration {
    inner: Arc<Inner>,
    key: String,
    generation: u64,
}
impl Drop for Registration {
    fn drop(&mut self) {
        let mut state = self.inner.state();
        if state
            .peers
            .get(&self.key)
            .is_some_and(|peer| peer.generation == self.generation)
        {
            state.peers.remove(&self.key);
            self.inner.changed();
        }
    }
}

// TLS may accept the entire plaintext while ciphertext is still queued.
// Include the flush in the same write deadline before releasing the budget.
async fn write_frame(writer: &mut Writer, frame: &[u8]) -> io::Result<()> {
    timeout(HANDSHAKE, async {
        writer.write_all(frame).await?;
        writer.flush().await
    })
    .await?
}

async fn exchange(mut link: Link, inner: Arc<Inner>) -> io::Result<()> {
    // Complete mutual authentication before a peer, a discovery hint, or
    // any client interest can be admitted to the fixed control overlay.
    let control = if let Some(plane) = &inner.control {
        let session = timeout(HANDSHAKE, plane.authenticate(&mut link)).await??;
        link.announcement = None; // explicit routes only; no implicit discovery
        Some(Arc::new(session))
    } else {
        None
    };
    let Link {
        lane,
        remote_size,
        mut reader,
        mut writer,
        addr,
        dialed,
        id,
        name,
        client_urls,
        gateway,
        announcement,
        ..
    } = link;
    let interest_lane = lane.for_interests(remote_size);
    let gw = inner.protocol == Protocol::Gateway;
    let key = if gw && !dialed {
        format!("in:{id}")
    } else {
        lane.key(&id)
    };
    let (tx, mut rx) = mpsc::channel::<Bytes>(1024);
    let cancel = Arc::new(Notify::new());
    let pending = Arc::new(AtomicUsize::new(0));
    let outstanding = AtomicUsize::new(0);
    let (generation, snapshot) = {
        let mut state = inner.state();
        if state.stopped {
            return Ok(());
        }
        if inner.protocol == Protocol::Leaf && !state.peers.is_empty() {
            return Err(bad("only one independent leaf link is supported"));
        }
        if gw
            && state.peers.values().any(|peer| {
                peer.gateway != gateway
                    || peer.id != id
                    || peer.name != name
                    || peer.dialed == dialed
            })
        {
            return Err(bad("gateway supports a single reciprocal pair"));
        }
        if state.peers.values().any(|p| p.name != name && p.id == id) {
            return Err(bad("route identity changed across physical lanes"));
        }
        if state.peers.values().any(|p| p.name == name && p.id != id) {
            return Err(bad("duplicate route server name"));
        }
        if let Some(peer) = state.peers.get(&key) {
            // If both sides dial concurrently, keep the same socket on both ends.
            let prefer_dial = inner.config.server_id < id;
            if peer.dialed == prefer_dial || dialed != prefer_dial {
                return Ok(());
            }
            peer.cancel.notify_one();
        }
        state.generation += 1;
        let generation = state.generation;
        // Build the snapshot and register the channel under one lock. All later
        // subscription deltas are written strictly after this snapshot.
        let mut snapshot = state
            .local
            .iter()
            .filter(|(sub, _)| lane.permits(&sub.account, &inner.options))
            .map(|(sub, n)| sub.encode(*n, inner.protocol, lane.account().is_some()))
            .collect::<Vec<_>>();
        if inner.protocol == Protocol::Leaf {
            snapshot.push(format!("LS+ $LDS.{}\r\n", inner.config.server_id).into());
        }
        if gw {
            if dialed {
                snapshot.clear();
            } else {
                snapshot.insert(0, gateway::command(&inner.config, 2));
                snapshot.push(gateway::command(&inner.config, 3));
            }
        }
        let configured = dialed && inner.config.seeds.contains(&addr);
        if let Some(hint) = announcement {
            hint.announce(
                &state,
                &state.live_config(&inner.config),
                &lane,
                dialed,
                configured,
            );
        }
        state.advertised |= !client_urls.is_empty();
        state.peers.insert(
            key.clone(),
            Peer {
                control: control.clone(),
                lane: lane.clone(),
                id: id.clone(),
                gateway,
                reply_map: HashMap::new(),
                client_urls,
                start: SystemTime::now(),
                last_activity: Cell::new(SystemTime::now()),
                in_msgs: 0,
                in_bytes: 0,
                out_msgs: Cell::new(0),
                out_bytes: Cell::new(0),
                generation,
                name,
                addr,
                dialed,
                configured,
                tx,
                cancel: cancel.clone(),
                pending: pending.clone(),
                limit: (inner.config.max_payload + 65538).max(8 * 1024 * 1024),
                interests: BTreeMap::new(),
            },
        );
        inner.changed();
        (generation, snapshot)
    };
    let _registration = Registration {
        inner: inner.clone(),
        key: key.clone(),
        generation,
    };
    let pump_out = async {
        for line in snapshot {
            write_frame(&mut writer, &line).await?;
        }
        let mut timer = tokio::time::interval(if gw {
            Duration::from_secs(15)
        } else {
            KEEPALIVE
        });
        timer.tick().await;
        loop {
            tokio::select! {
                _ = timer.tick() => {
                    if outstanding.fetch_add(1,Ordering::Relaxed) >= 2 {
                        return Err(io::ErrorKind::TimedOut.into());
                    }
                    write_frame(&mut writer, b"PING\r\n").await?;
                },
                frame = rx.recv() => {
                    let Some(line) = frame else {return Ok::<(),io::Error>(());};
                    write_frame(&mut writer, &line).await?;
                    pending.fetch_sub(line.len(),Ordering::Relaxed);
                }
            }
        }
    };
    let pump_in = async {
        let mut serial = 0;
        let frame_limit = if control.is_some() {
            inner.config.max_payload.max(control::MAX_WIRE)
        } else {
            inner.config.max_payload
        };
        loop {
            let frame =
                wire::read_link(&mut reader, frame_limit, inner.protocol, lane.account()).await?;
            if let Some(session) = &control {
                match &frame {
                    Frame::Message(p) if control::reserved(p) => {
                        let payload = session.open(p, &mut serial)?;
                        let state = inner.state();
                        if !state
                            .peers
                            .get(&key)
                            .is_some_and(|peer| peer.generation == generation)
                        {
                            return Ok(());
                        }
                        let channel = &inner
                            .control
                            .as_ref()
                            .expect("authenticated overlay")
                            .inbound;
                        channel
                            .try_send(ControlPacket {
                                from: session.peer_id(&id, generation),
                                payload,
                            })
                            .map_err(|_| bad("replica control channel unavailable"))?;
                        continue;
                    }
                    Frame::Message(p)
                        if p.payload.len().saturating_add(p.headers.len())
                            > inner.config.max_payload =>
                    {
                        return Err(bad("Core payload exceeds declared limit"))
                    }
                    // This fixed overlay does not negotiate topology after admission.
                    Frame::Info(_) => return Err(bad("unexpected fixed route announcement")),
                    _ => {}
                }
            }
            let mut state = inner.state();
            if let Frame::Info(info) = &frame {
                if inner.protocol == Protocol::Route && info["server_id"] == id {
                    wire::validate_handshake(&state.live_config(&inner.config), info, false)?;
                    state.advertised |= !wire::client_urls(info).is_empty();
                }
            }
            let Some(peer) = state
                .peers
                .get_mut(&key)
                .filter(|peer| peer.generation == generation)
            else {
                return Ok::<(), io::Error>(());
            };
            peer.last_activity.set(SystemTime::now());
            match frame {
                Frame::Ping => {
                    peer.send(Bytes::from_static(b"PONG\r\n"));
                }
                Frame::Pong => {
                    outstanding.store(0, Ordering::Relaxed);
                }
                Frame::Ok => (),
                Frame::Info(info) => {
                    if gw {
                        gateway::update(&info, &peer.gateway)?;
                    } else if inner.protocol == Protocol::Leaf {
                        if leaf::validate(&inner.config, &info, false)?.0 != id {
                            return Err(bad("leaf identity changed"));
                        }
                    } else if info["server_id"] == id {
                        let urls = wire::client_urls(&info);
                        if peer.client_urls != urls {
                            peer.client_urls = urls;
                            inner.changed();
                        }
                    } else {
                        mesh::discover(&inner, &mut state, &key, &info);
                    }
                }
                Frame::Connect(_) => return Err(bad("unexpected CONNECT")),
                Frame::Account(account, on) => {
                    if !gw || !dialed {
                        return Err(bad("unexpected gateway account frame"));
                    }
                    if !on {
                        peer.interests.retain(|sub, _| sub.account != account);
                    }
                }
                Frame::Interest(sub, n) => {
                    if !interest_lane.permits(&sub.account, &inner.options) {
                        return Err(bad("interest on wrong account route"));
                    }
                    if gw {
                        if !dialed {
                            return Err(bad("gateway received interest on inbound link"));
                        }
                        if sub.account != "$G" {
                            continue;
                        }
                    }
                    if inner.protocol == Protocol::Leaf && sub.filter.starts_with("$LDS.") {
                        if sub.filter[5..] == inner.config.server_id {
                            return Err(bad("looped leaf subscription"));
                        }
                        continue;
                    }
                    if n == 0 {
                        peer.interests.remove(&sub);
                    } else {
                        peer.interests.insert(sub, n);
                    }
                }
                Frame::Message(mut p) => {
                    if !lane.permits(&p.account, &inner.options) {
                        return Err(bad("publication on wrong account route"));
                    }
                    let mapped_reply = gw && gateway::reserved(&p.subject);
                    if gw {
                        if dialed {
                            return Err(bad("gateway received message on outgoing link"));
                        }
                        if p.account != "$G" {
                            continue;
                        }
                        if gateway::reserved(&p.subject) {
                            let prefix = gateway::prefix(
                                &inner.config.cluster_name,
                                &inner.config.server_id,
                            );
                            let Some(subject) = p.subject.strip_prefix(&prefix) else {
                                continue;
                            };
                            p.subject = subject.to_owned();
                        }
                        if let Some(ref mut reply) = p.reply {
                            if gateway::reserved(reply) {
                                let prefix = gateway::prefix(&peer.gateway, &peer.id);
                                let Some(original) = reply.strip_prefix(&prefix) else {
                                    continue;
                                };
                                *reply = original.to_owned();
                                let now = Instant::now();
                                if peer.reply_map.len() >= 1024 {
                                    peer.reply_map.retain(|_, expires| *expires > now);
                                }
                                if peer.reply_map.len() < 16384 {
                                    peer.reply_map
                                        .insert(reply.clone(), now + gateway::REPLY_WINDOW);
                                }
                            }
                        }
                    }
                    peer.in_msgs = peer.in_msgs.saturating_add(1);
                    peer.in_bytes = peer
                        .in_bytes
                        .saturating_add((p.headers.len() + p.payload.len()) as u64);
                    if mapped_reply && p.queues.is_empty() {
                        // Like upstream pmrIgnoreEmptyQueueFilter: the return
                        // gateway did not have to wait for our RS+ to arrive.
                        p.queues = state
                            .local
                            .keys()
                            .filter(|sub| sub.matches(&p.account, &p.subject))
                            .filter_map(|sub| sub.queue.clone())
                            .collect::<BTreeSet<_>>()
                            .into_iter()
                            .collect();
                    }
                    // Only deliver if this account really has matching local
                    // interest. This also drops stale messages after unsubscribe.
                    if state.local.keys().any(|sub| {
                        sub.matches(&p.account, &p.subject)
                            && sub.queue.as_ref().is_none_or(|q| p.queues.contains(q))
                    }) {
                        inner
                            .inbound
                            .send(p)
                            .map_err(|_| bad("local broker stopped"))?;
                    }
                }
            }
        }
    };
    tokio::select! {
        value = pump_in => value,
        value = pump_out => value,
        _ = cancel.notified() => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn queue_weight_boundaries() {
        let peers = [("first", 2), ("second", 1)];
        let sample = (0..5).map(|i| super::choose(&peers, i)).collect::<Vec<_>>();
        assert_eq!(
            sample,
            [Some("first"), Some("first"), Some("second"), None, None]
        );
    }
}
