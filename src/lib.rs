//! Native, in-process Rust NATS server. No Go runtime or subprocess is used.
//!
//! Library entry points never install process signal handlers. Dropping the
//! handle requests shutdown; await [Server::shutdown] when reusing a port or
//! storage directory immediately afterwards.
//!
//! ```no_run
//! # async fn demo() -> Result<(), nats_server_rust::Error> {
//! use nats_server_rust::{Server, Options};
//! let server = Server::start(Options::localhost()).await?;
//! println!("nats://{}", server.local_addr());
//! server.shutdown().await?;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
mod accounts;
mod auth;
mod broker;
mod config;
mod control;
mod delivery;
mod fields;
mod gateway_config;
mod interest;
mod js_dispatch;
mod leaf_config;
mod listener_auth;
mod logging;
mod monitor;
mod mqtt_server;
#[cfg(target_os = "linux")]
mod process_usage;
mod profile;
mod proto;
#[cfg(feature = "replica-ingress")]
mod replica_ingress;
#[cfg(all(feature = "replica-ingress", target_os = "linux"))]
pub use replica_ingress::staged::{run_cli_with_local_replica, LocalReplicaOptions, StagedRoutes};
#[cfg(feature = "replica-ingress")]
pub use replica_ingress::{RoutedListeners, RoutedReplicaOptions};
mod route_config;
mod send_queue;
mod server_properties;
mod storage_guard;
mod subject;
mod system;
mod transport_config;
mod write_budget;
use broker::{Broker, Client};
use bytes::BytesMut;
use config::Config;
use nats_rust_routes::Routes;
use nats_rust_transports::BoxIo;
use proto::{Codec, Command};
use std::{
    io,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::{self, timeout, timeout_at, Instant},
};
pub const VERSION: &str = "2.15.4";
type Shared = Arc<Mutex<Broker>>;
pub type Error = Box<dyn std::error::Error + Send + Sync>;
struct Session {
    shared: Shared,
    id: u64,
}
impl Drop for Session {
    fn drop(&mut self) {
        if let Ok(mut s) = self.shared.lock() {
            s.remove(self.id)
        }
    }
}

async fn verify_login(
    opts: proto::Connect,
    nonce: String,
    policy: Arc<auth::Auth>,
    listener: auth::Listener,
    deadline: Instant,
) -> io::Result<(proto::Connect, Option<Arc<auth::Principal>>)> {
    if Instant::now() >= deadline {
        return Err(io::ErrorKind::TimedOut.into());
    }
    if !policy.required() {
        return Ok((opts, Some(Arc::default())));
    }
    let verification = tokio::task::spawn_blocking(move || {
        let identity = policy.authenticate(&opts, &nonce, listener);
        (opts, identity)
    });
    let verified = timeout_at(deadline, verification).await??;
    if Instant::now() >= deadline {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(verified)
}

async fn client(
    mut stream: TcpStream,
    peer: SocketAddr,
    shared: Shared,
    ws: bool,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let local = stream.local_addr()?;
    let cfg = shared.lock().unwrap().cfg.clone();
    let tls = if ws {
        cfg.transports
            .ws
            .as_ref()
            .is_some_and(|w| w.2.tls.is_some())
    } else {
        cfg.transports.tls.is_some()
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    let c = Client::new(peer, local, tx, cfg.max_pending, ws, tls);
    let listener = c.listener();
    let pending = c.pending.clone();
    let queue = c.send_queue.clone();
    let stop = c.stop.clone();
    let stopped = stop.clone();
    let registered = {
        let mut broker = shared.lock().unwrap();
        if !Arc::ptr_eq(&cfg, &broker.cfg) {
            return Ok(());
        }
        broker.register(c)
    };
    let Some((id, info)) = registered else {
        if !tls && !ws {
            stream
                .write_all(b"-ERR 'maximum connections exceeded'\r\n")
                .await?
        }
        return Ok(());
    };
    let guard = Session {
        shared: shared.clone(),
        id,
    };
    let mut socket: BoxIo = if ws {
        let Some((_, _, ws)) = &cfg.transports.ws else {
            return Ok(());
        };
        ws.accept(stream).await?
    } else if let Some(tls) = &cfg.transports.tls {
        tls.accept(stream, info.as_bytes()).await?
    } else {
        Box::new(stream)
    };
    if ws || !tls {
        socket.write_all(info.as_bytes()).await?;
        socket.flush().await?
    }
    let (mut rd, mut wr) = tokio::io::split(socket);
    let deadline = cfg.timeout;
    let policy = cfg.write_timeout;
    let broker = Arc::downgrade(&shared);
    let mut writer = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            let _writing = queue.begin_write();
            let result = write_budget::send(&mut wr, &bytes, &pending, deadline, policy, |retry| {
                broker
                    .upgrade()
                    .is_some_and(|shared| shared.lock().unwrap().record_write_timeout(id, retry))
            })
            .await;
            if result.is_err() {
                // Do not attempt another flush after a terminal write error.
                stopped.notify_one();
                return;
            }
        }
        let _ = wr.shutdown().await;
    });
    let mut buf = BytesMut::with_capacity(16 * 1024);
    let mut codec = Codec::default();
    let mut headers = false;
    let mut auth = cfg.auth_for(listener).required();
    let expires = Instant::now() + cfg.auth_timeout_for(listener);
    let mut ping = time::interval_at(Instant::now() + cfg.ping_interval, cfg.ping_interval);
    ping.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    let mut pings = 0;
    'outer: loop {
        tokio::select! {
         _=stop.notified()=>break,
         _=time::sleep_until(expires),if auth=>{if let Some(c)=shared.lock().unwrap().clients.get(&id){c.err("Authentication Timeout")}break},
         _=ping.tick()=>{
          let mut b=shared.lock().unwrap();
          let max=b.cfg.max_pings;
          let Some(c)=b.clients.get_mut(&id)else{break};
          if pings>=max{c.err("Stale Connection");b.stale+=1;break}
          pings+=1;c.note_ping();c.send("PING\r\n");
         }
         n=rd.read_buf(&mut buf)=>{
          if !matches!(n,Ok(x)if x>0){break}
          let current=shared.lock().unwrap().cfg.clone();
          loop{
           match codec.parse(&mut buf,current.max_line,current.max_connect_line,current.max_payload,headers){
            Ok(None)=>break,
            Err(e)=>{if let Some(c)=shared.lock().unwrap().clients.get(&id){c.err(e)}break 'outer},
            Ok(Some(Command::Connect(opts)))=>{
             let nonce={let b=shared.lock().unwrap();let Some(c)=b.clients.get(&id)else{break 'outer};c.nonce.clone()};
             let policy=current.auth_for(listener).clone();
             let deadline=if auth{expires}else{Instant::now()+current.auth_timeout_for(listener)};
             let (opts,identity)=match verify_login(opts,nonce,policy,listener,deadline).await{
               Ok(result)=>result,
               Err(err)=>{
                 if let Some(c)=shared.lock().unwrap().clients.get(&id) {
                   if err.kind()==io::ErrorKind::TimedOut{c.err("Authentication Timeout")}
                 }
                 break 'outer
               }
             };
             headers=opts.headers&&current.headers;
             if !shared.lock().unwrap().connect(id,opts,identity,&current){break 'outer}
             auth=false;
            }
            Ok(Some(cmd))=>{
             if matches!(cmd,Command::Pong){pings=0}
             if !shared.lock().unwrap().handle(id,cmd){break 'outer}
            }
           }
          }
         }
        }
    }
    drop(guard);
    if timeout(Duration::from_millis(500), &mut writer)
        .await
        .is_err()
    {
        writer.abort()
    }
    Ok(())
}
fn ports_file(
    cfg: &Config,
    ws: Option<SocketAddr>,
    routes: Option<&Routes>,
) -> Result<Option<PathBuf>, Error> {
    let Some(dir) = &cfg.ports_dir else {
        return Ok(None);
    };
    let exe = std::env::current_exe()?;
    let name = exe.file_name().unwrap().to_string_lossy();
    let path = dir.join(format!("{name}_{}.ports", std::process::id()));
    let mut data = serde_json::json!({"nats":[format!("{}://{}:{}",if cfg.transports.tls.is_some(){"tls"}else{"nats"},cfg.host,cfg.port)]});
    if let Some(port) = cfg.profile {
        let addr = SocketAddr::new(profile::profile_host(&cfg.host)?, port);
        data["profile"] = serde_json::json!([format!("http://{addr}")]);
    }
    if let Some(port) = cfg.monitor {
        data["monitoring"] = serde_json::json!([format!(
            "{}://{}:{}",
            if cfg.https { "https" } else { "http" },
            cfg.http_host.as_ref().unwrap_or(&cfg.host),
            port
        )])
    }
    if let Some(w) = ws {
        let scheme = if cfg.transports.ws.as_ref().unwrap().2.tls.is_some() {
            "wss"
        } else {
            "ws"
        };
        data["websocket"] = serde_json::json!([format!("{scheme}://{w}")])
    }
    if let Some(r) = routes {
        if let Some(address) = r.listener_addr() {
            if r.is_gateway() {
                data["gateway"] = serde_json::json!([format!("nats://{address}")])
            } else if r.is_leaf() {
                data["leafnodes"] = serde_json::json!([format!("nats://{address}")])
            } else {
                data["cluster"] = serde_json::json!([format!("nats-route://{address}")])
            }
        }
    }
    let tmp = path.with_extension("ports.tmp");
    std::fs::write(&tmp, serde_json::to_vec(&data)?)?;
    std::fs::rename(tmp, &path)?;
    Ok(Some(path))
}
/// Server configuration for in-process use. Unlike the standalone CLI,
/// Options::default() chooses an ephemeral, loopback-only client listener.
#[derive(Clone)]
pub struct Options(Config);
impl Default for Options {
    fn default() -> Self {
        Self::localhost()
    }
}
impl Options {
    pub fn localhost() -> Self {
        let mut c = Config::default();
        c.host = "127.0.0.1".into();
        c.port = 0;
        Self(c)
    }
    /// Load an ordinary NATS config, including listener settings, from disk.
    pub fn from_file(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        let mut cfg = Config::load(
            path.as_ref()
                .to_str()
                .ok_or("non-UTF8 configuration path")?,
        )?;
        cfg.apply(&[])?;
        cfg.validate()?;
        Ok(Self(cfg))
    }
    pub fn from_text(input: &str) -> Result<Self, Error> {
        let map = nats_conf::parse(input)?;
        let mut cfg = Config::from_map(&map)?;
        cfg.apply(&[])?;
        cfg.validate()?;
        Ok(Self(cfg))
    }
    pub fn listen(mut self, address: SocketAddr) -> Self {
        self.0.host = address.ip().to_string();
        self.0.port = address.port();
        self
    }
    pub fn monitor(mut self, address: SocketAddr) -> Self {
        self.0.http_host = Some(address.ip().to_string());
        self.0.monitor = Some(address.port());
        self
    }
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.0.name = Some(name.into());
        self
    }
    pub fn token(mut self, token: impl Into<String>) -> Self {
        Arc::make_mut(&mut self.0.auth).token = Some(token.into());
        self
    }
    pub fn jetstream(mut self, directory: impl Into<PathBuf>) -> Self {
        self.0.jetstream = true;
        self.0.store_dir = directory.into();
        self
    }
    pub fn max_payload(mut self, bytes: usize) -> Self {
        self.0.max_payload = bytes;
        self
    }
}
/// A running server. The Owner can inspect counters without enabling a public
/// monitor, reload policy, and stop without sending process-wide OS signals.
pub struct Server {
    state: Shared,
    addr: SocketAddr,
    http: Option<SocketAddr>,
    profile_addr: Option<SocketAddr>,
    ws: Option<SocketAddr>,
    mqtt: Option<SocketAddr>,
    stop: tokio::sync::oneshot::Sender<()>,
    drain: Arc<tokio::sync::Notify>,
    join: tokio::task::JoinHandle<Result<(), Error>>,
}
impl Server {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
    pub fn profiler_addr(&self) -> Option<SocketAddr> {
        self.profile_addr
    }
    pub fn monitoring_addr(&self) -> Option<SocketAddr> {
        self.http
    }
    pub fn mqtt_addr(&self) -> Option<SocketAddr> {
        self.mqtt
    }
    pub fn websocket_addr(&self) -> Option<SocketAddr> {
        self.ws
    }
    pub fn server_id(&self) -> String {
        self.state.lock().unwrap().id.clone()
    }
    pub fn report(&self, target: &str) -> Option<serde_json::Value> {
        monitor::report(&self.state.lock().unwrap(), target)
    }
    pub fn reload(&self, options: Options) -> Result<(), Error> {
        let mut cfg = options.0;
        cfg.validate()?;
        let mut b = self.state.lock().unwrap();
        if cfg.port == 0 {
            cfg.port = b.cfg.port
        }
        if cfg.profile == Some(0) {
            cfg.profile = b.cfg.profile;
        }
        if cfg.monitor == Some(0) {
            cfg.monitor = b.cfg.monitor
        }
        b.reload(cfg)?;
        Ok(())
    }
    /// Enter lame-duck mode: stop accepting new client connections, notify
    /// existing protocol-1 clients and spread disconnects over the drain window.
    pub fn begin_drain(&self) {
        self.drain.notify_one();
    }
    pub async fn shutdown(self) -> Result<(), Error> {
        let _ = self.stop.send(());
        self.join.await?
    }
    pub async fn start(options: Options) -> Result<Self, Error> {
        Self::start_inner(
            options,
            #[cfg(feature = "replica-ingress")]
            None,
        )
        .await
    }
    async fn start_inner(
        options: Options,
        #[cfg(feature = "replica-ingress")] ingress: Option<replica_ingress::Setup>,
    ) -> Result<Self, Error> {
        let mut cfg = options.0;
        #[cfg(feature = "replica-ingress")]
        let (handler, control, catalog, staged) = match ingress {
            Some(replica_ingress::Setup::Immediate {
                handler,
                control,
                catalog,
            }) => (Some(handler), control, catalog, None),
            #[cfg(target_os = "linux")]
            Some(replica_ingress::Setup::Staged(stage)) => (None, None, true, Some(stage)),
            None => (None, None, false, None::<replica_ingress::Staging>),
        };
        #[cfg(feature = "replica-ingress")]
        let server_key = control
            .as_ref()
            .map(|c| c.pins.own.public_key())
            .or_else(|| staged.as_ref().map(|stage| stage.id.clone()));
        #[cfg(not(feature = "replica-ingress"))]
        let server_key: Option<String> = None;
        #[cfg(feature = "replica-ingress")]
        if control.is_some() {
            #[cfg(all(feature = "local-enrollment", target_os = "linux"))]
            if cfg.private_routes.is_some() {
                return Err("private routes require a sealed TLS deployment".into());
            }
            cfg.validate_routed_replica()?;
        } else if staged.is_none() {
            cfg.validate()?;
        } // Only preflighted local or private profiles can stage Core.
        #[cfg(not(feature = "replica-ingress"))]
        cfg.validate()?;
        #[cfg(feature = "replica-ingress")]
        let (pending, control) = match control {
            Some(c) => (c.listeners, Some((c.pins, c.ready))),
            None => (None, None),
        };
        #[cfg(feature = "replica-ingress")]
        let (listener, route_listener, handoff) = if let Some(stage) = staged {
            stage.client.set_nonblocking(true)?;
            (
                TcpListener::from_std(stage.client)?,
                None,
                Some(stage.handoff),
            )
        } else if let Some(pair) = pending {
            let expected = SocketAddr::new(cfg.host.parse()?, cfg.port);
            if pair.client.local_addr()? != expected
                || Some(pair.route.local_addr()?) != cfg.cluster.as_ref().map(|c| c.listen)
                || pair.route.local_addr()? == expected
            {
                return Err("prebound listeners do not match replica endpoints".into());
            }
            pair.client.set_nonblocking(true)?;
            (TcpListener::from_std(pair.client)?, Some(pair.route), None)
        } else {
            (
                TcpListener::bind((cfg.host.as_str(), cfg.port)).await?,
                None,
                None,
            )
        };
        #[cfg(not(feature = "replica-ingress"))]
        let listener = TcpListener::bind((cfg.host.as_str(), cfg.port)).await?;
        let addr = listener.local_addr()?;
        cfg.port = addr.port();
        let profiler = if let Some(port) = cfg.profile {
            let m =
                TcpListener::bind(SocketAddr::new(profile::profile_host(&cfg.host)?, port)).await?;
            cfg.profile = Some(m.local_addr()?.port());
            Some(m)
        } else {
            None
        };
        let profile_addr = profiler.as_ref().map(|p| p.local_addr()).transpose()?;
        let mon = if let Some(port) = cfg.monitor {
            let m =
                TcpListener::bind((cfg.http_host.as_deref().unwrap_or(&cfg.host), port)).await?;
            cfg.monitor = Some(m.local_addr()?.port());
            Some(m)
        } else {
            None
        };
        let ws_listener = if let Some((host, port, _)) = &cfg.transports.ws {
            Some(TcpListener::bind((host.as_str(), *port)).await?)
        } else {
            None
        };
        let http = mon.as_ref().map(|m| m.local_addr()).transpose()?;
        let ws = ws_listener.as_ref().map(|m| m.local_addr()).transpose()?;
        let mut broker = match server_key {
            // The backend exclusively owns storage; there must be no second
            // local engine producing ACKs or opening its own store.
            Some(id) => Broker::with_dispatch(cfg, id, js_dispatch::JetStream::default())?,
            None => Broker::new(cfg, nkeys::KeyPair::new_server().public_key())?,
        };
        #[cfg(feature = "replica-ingress")]
        let replica = {
            if handoff.is_some() {
                broker.replica = Some(replica_ingress::Ingress::Waiting);
            }
            handler.map(|h| {
                let (queue, rx) = mpsc::channel(32);
                broker.replica = Some(replica_ingress::Ingress::Fixed { queue, catalog });
                (rx, h)
            })
        };
        let mqtt_listener = mqtt_server::Listener::bind(&broker.cfg).await?;
        let mqtt = mqtt_listener.as_ref().map(|m| m.local_addr()).transpose()?;
        let (tx, mut inbound) = mpsc::unbounded_channel();
        let cluster = broker.cfg.cluster.clone();
        #[cfg(feature = "replica-ingress")]
        let cluster = cluster.filter(|_| handoff.is_none());
        #[cfg(feature = "replica-ingress")]
        let handoff = handoff.map(|request| (request, tx.clone()));
        if let Some(mut cluster) = cluster {
            cluster.server_id = broker.id.clone();
            cluster.server_name = broker.name.clone();
            let normal = |config, inbound| {
                Routes::start_with_reports(
                    config,
                    inbound,
                    addr,
                    broker.cfg.route_options.clone(),
                    Some(broker.dial_reporter.clone()),
                )
            };
            #[cfg(feature = "replica-ingress")]
            let routes = if let Some((pins, ready)) = control {
                let reporter = Some(broker.dial_reporter.clone());
                let channel = match route_listener {
                    Some(socket) => {
                        Routes::start_controlled_prebound(cluster, tx, pins, reporter, socket)
                            .await?
                    }
                    None => Routes::start_controlled(cluster, tx, pins, reporter).await?,
                };
                let routes = channel.routes.clone();
                ready
                    .send(channel)
                    .map_err(|_| "replica host disconnected")?;
                routes
            } else {
                normal(cluster, tx).await?
            };
            #[cfg(not(feature = "replica-ingress"))]
            let routes = normal(cluster, tx).await?;
            broker.routes = Some(routes);
        } else if let Some(mut leaf) = broker.cfg.leaf.clone() {
            leaf.server_id = broker.id.clone();
            leaf.server_name = broker.name.clone();
            broker.routes = Some(
                Routes::start_leaf_with_reports(leaf, tx, Some(broker.dial_reporter.clone()))
                    .await?,
            );
        } else if let Some(mut gateway) = broker.cfg.gateway.clone() {
            gateway.server_id = broker.id.clone();
            gateway.server_name = broker.name.clone();
            broker.routes = Some(
                Routes::start_gateway_with_reports(gateway, tx, Some(broker.dial_reporter.clone()))
                    .await?,
            );
        }
        if let Some(file) = broker.cfg.pid.as_ref() {
            std::fs::write(file, std::process::id().to_string())?
        }
        let ports = ports_file(&broker.cfg, ws, broker.routes.as_ref())?;
        let route_updates = broker
            .routes
            .as_ref()
            .filter(|_| broker.cfg.cluster.is_some())
            .map(Routes::changes);
        let js = broker.jetstream.has_accounts();
        let replay_wake = broker.replay_wake.clone();
        let shared = Arc::new(Mutex::new(broker));
        let state = shared.clone();
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let drain = Arc::new(tokio::sync::Notify::new());
        let draining = drain.clone();
        let join = tokio::spawn(async move {
            let mut listener = Some(listener);
            let mut ws_listener = ws_listener;
            let mut next_close = Instant::now();
            let mut delay = Duration::ZERO;
            let mut tasks = tokio::task::JoinSet::new();
            #[cfg(feature = "replica-ingress")]
            if let Some((rx, handler)) = replica {
                tasks.spawn(replica_ingress::serve(rx, handler, false, shared.clone()));
            }
            #[cfg(feature = "replica-ingress")]
            if let Some((request, inbound)) = handoff {
                tasks.spawn(replica_ingress::activation::attach(
                    request,
                    inbound,
                    shared.clone(),
                ));
            }
            if let Some(mut updates) = route_updates {
                let s = shared.clone();
                tasks.spawn(async move {
                    while updates.changed().await.is_ok() {
                        s.lock().unwrap().broadcast_discovery()
                    }
                });
            }
            if let Some(listener) = profiler {
                tasks.spawn(profile::run(listener));
            }
            if let Some(mon) = mon {
                tasks.spawn(monitor::run(mon, shared.clone()));
            }
            if let Some(mqtt) = mqtt_listener {
                tasks.spawn(mqtt.run(shared.clone()));
            }
            let mut tick = time::interval(Duration::from_millis(if js { 50 } else { 1000 }));
            tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
            let mut replay_at = None;
            let result: Result<(), Error> = loop {
                // The ordinary tick still handles expiration and heartbeats.
                // Active historical replays can request a nearer wake without
                // increasing timer frequency for other traffic.
                let scheduled = replay_at;
                tokio::select! {
                 _=&mut stopped=>break Ok(()),
                 _=draining.notified(), if listener.is_some()=>{
                    drop(listener.take());
                    drop(ws_listener.take());
                    let mut b=shared.lock().unwrap();
                    b.log.event("INF",format_args!("Entering lame duck mode"));
                    b.begin_drain();
                    if b.clients.is_empty(){break Ok(())}
                    next_close=Instant::now()+b.cfg.grace;
                    delay=((b.cfg.lame_duck-b.cfg.grace)/b.clients.len().max(1) as u32).min(Duration::from_secs(1));
                 }
                 _=time::sleep_until(next_close), if listener.is_none()=>{
                    let mut b=shared.lock().unwrap();
                    let Some((&id,c))=b.clients.first_key_value() else {break Ok(())};
                    c.stop.notify_one();
                    b.remove(id);
                    if b.clients.is_empty(){break Ok(())}
                    next_close=Instant::now()+delay;
                 }
                 Some(msg)=inbound.recv()=>shared.lock().unwrap().inbound(msg),
                 _=replay_wake.notified(), if js=>{
                    replay_at = shared.lock().unwrap().next_replay_tick();
                 },
                 _=async { time::sleep_until(scheduled.unwrap()).await }, if scheduled.is_some()=>{
                    let mut b = shared.lock().unwrap();
                    b.tick();
                    replay_at = b.next_replay_tick();
                 },
                 _=tick.tick()=>{
                    let mut b = shared.lock().unwrap();
                    b.tick();
                    if js {
                        replay_at = b.next_replay_tick();
                    }
                 },
                 Some(exit)=tasks.join_next(),if !tasks.is_empty()=>if let Err(e)=exit{if e.is_panic(){break Err(e.into())}},
                 incoming=async{listener.as_ref().unwrap().accept().await},if listener.is_some()=>match incoming{
                  Ok((stream,addr))=>{let s=shared.clone();tasks.spawn(async move{let _=client(stream,addr,s,false).await;});}
                  Err(e)=>break Err(e.into())
                 },
                 incoming=async{ws_listener.as_ref().unwrap().accept().await},if ws_listener.is_some()=>match incoming{
                  Ok((stream,addr))=>{let s=shared.clone();tasks.spawn(async move{let _=client(stream,addr,s,true).await;});}
                  Err(e)=>break Err(e.into())
                 },
                }
            };
            drop(listener);
            drop(ws_listener);
            {
                let mut b = shared.lock().unwrap();
                if let Some(routes) = b.routes.take() {
                    routes.shutdown()
                }
                for c in b.clients.values() {
                    c.stop.notify_one()
                }
            }
            // The readers own the subscriptions; stop them before releasing disk
            // locks. Monitor requests may retain a snapshot but cannot continue I/O.
            tasks.shutdown().await;
            {
                let mut b = shared.lock().unwrap();
                b.jetstream.close();
                b.clients.clear();
            }
            if let Some(file) = ports {
                let _ = std::fs::remove_file(file);
            }
            result
        });
        Ok(Self {
            addr,
            http,
            profile_addr,
            ws,
            mqtt,
            state,
            stop,
            drain,
            join,
        })
    }
}
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(3);
const REPLICA_STOP_TIMEOUT: Duration = Duration::from_secs(8);

type Transfer = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Option<String>, &'static str>> + Send>,
>;

/// The linked replication backend must finish when the CLI drops its stop
/// sender. Unexpected termination instead stops the broker, never a fallback
/// to a local unreplicated store.
struct CliService {
    stop: tokio::sync::oneshot::Sender<()>,
    done: tokio::task::JoinHandle<Result<(), Error>>,
    transfer: Option<Transfer>,
}

#[cfg(feature = "replica-ingress")]
pub struct CliReplica {
    server: Server,
    service: CliService,
}

#[cfg(feature = "replica-ingress")]
impl CliReplica {
    pub fn new(
        server: Server,
        stop: tokio::sync::oneshot::Sender<()>,
        done: tokio::task::JoinHandle<Result<(), Error>>,
    ) -> Self {
        Self {
            server,
            service: CliService {
                stop,
                done,
                transfer: None,
            },
        }
    }

    /// Run once on SIGTERM, while authenticated routes and the Raft core
    /// still exist. A backend still starting up should return immediately.
    pub fn with_leader_transfer(
        mut self,
        transfer: impl std::future::Future<Output = Result<Option<String>, &'static str>>
            + Send
            + 'static,
    ) -> Self {
        self.service.transfer = Some(Box::pin(transfer));
        self
    }
}

async fn before_stop(
    transfer: Option<Transfer>,
    terminate: bool,
    budget: Duration,
) -> Result<Option<String>, &'static str> {
    match (terminate, transfer) {
        (true, Some(task)) => timeout(budget, task)
            .await
            .map_err(|_| "deadline exceeded")?,
        _ => Ok(None),
    }
}

/// Distribution entry for statically linked replica backends. Validation
/// runs for both -t and normal startup. The returned future is polled only
/// for actual startup; prepare must not bind, provision, or modify storage.
/// Profiles without clustered JetStream use the very same standalone path.
#[cfg(feature = "replica-ingress")]
pub async fn run_cli_with_replica<F, Fut>(prepare: F) -> Result<(), Error>
where
    F: FnOnce(RoutedReplicaOptions) -> Result<Fut, Error>,
    Fut: std::future::Future<Output = Result<CliReplica, Error>>,
{
    run_replica_cli(|cfg, _| {
        cfg.validate_routed_replica()?;
        storage_guard::validate_replica(&cfg.store_dir)?;
        prepare(RoutedReplicaOptions::checked(cfg.clone()))
    })
    .await
}

#[cfg(feature = "replica-ingress")]
async fn run_replica_cli<F, Fut>(prepare: F) -> Result<(), Error>
where
    F: FnOnce(&mut Config, &[(String, String)]) -> Result<Fut, Error>,
    Fut: std::future::Future<Output = Result<CliReplica, Error>>,
{
    let Some((cfg, prepared)) = replica_config(std::env::args().skip(1), prepare)? else {
        return Ok(());
    };
    run_cli_inner(cfg, |options| async move {
        match prepared {
            Some(launch) => {
                let CliReplica { server, service } = launch.await?;
                Ok((server, Some(service)))
            }
            None => Ok((Server::start(options).await?, None)),
        }
    })
    .await
}

// Keep validation synchronous. Only a serving invocation can carry the
// unpolled launch future out of this function. Standalone has no such future.
#[cfg(feature = "replica-ingress")]
fn replica_config<T>(
    args: impl Iterator<Item = String>,
    prepare: impl FnOnce(&mut Config, &[(String, String)]) -> Result<T, Error>,
) -> Result<Option<(Config, Option<T>)>, Error> {
    let mut factory = Some(prepare);
    let mut prepared = None;
    let cfg = Config::parse_argv_with(args, |cfg, reload, cli| {
        if !cfg.jetstream || cfg.cluster.is_none() {
            return cfg.validate();
        }
        if reload {
            return Err("replicated JetStream configuration requires restart".into());
        }
        let prepare = factory.take().ok_or("duplicate replica startup")?;
        prepared = Some(prepare(cfg, cli).map_err(|err| err.to_string())?);
        Ok(())
    })?;
    Ok(cfg.map(|cfg| (cfg, prepared)))
}

/// CLI-only signal handling. No signal is registered by Server::start.
pub async fn run_cli() -> Result<(), Error> {
    let Some(cfg) = Config::parse()? else {
        return Ok(());
    };
    run_cli_inner(cfg, |options| async move {
        Ok((Server::start(options).await?, None))
    })
    .await
}

async fn run_cli_inner<F, Fut>(cfg: Config, start: F) -> Result<(), Error>
where
    F: FnOnce(Options) -> Fut,
    Fut: std::future::Future<Output = Result<(Server, Option<CliService>), Error>>,
{
    #[cfg(unix)]
    let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    #[cfg(unix)]
    let mut reopen = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())?;
    #[cfg(unix)]
    let mut ldm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined2())?;
    let legacy_domain = cfg
        .default_js_domain
        .as_ref()
        .is_some_and(|d| !d.is_empty());
    let protocol = if cfg.https { "https" } else { "http" };
    // Install the signal handlers before startup can expose a listening
    // socket. In particular, a cancellable store claim may still be pending.
    let signal = shutdown_signal();
    tokio::pin!(signal);
    let (mut server, mut service) = tokio::select! {
        biased;
        _ = &mut signal => return Ok(()),
        started = start(Options(cfg)) => started?,
    };
    let log = server.state.lock().unwrap().log.clone();
    log.event("INF", format_args!("Starting nats-server Rust v{VERSION}"));
    if legacy_domain {
        log.event(
            "WRN",
            format_args!("The option `default_js_domain` is a temporary backwards compatibility measure and will be removed"),
        );
    }
    if let Some(addr) = server.profiler_addr() {
        log.event("INF", format_args!("profiling port: {}", addr.port()));
    }
    if let Some(addr) = server.monitoring_addr() {
        log.event("INF", format_args!("Starting {protocol} monitor on {addr}"))
    }
    if let Some(addr) = server.mqtt_addr() {
        log.event(
            "INF",
            format_args!("Listening for MQTT connections on {addr}"),
        )
    }
    if let Some(addr) = server.websocket_addr() {
        log.event(
            "INF",
            format_args!("Listening for WebSocket connections on {addr}"),
        )
    }
    if let Some(routes) = &server.state.lock().unwrap().routes {
        if let Some(address) = routes.listener_addr() {
            log.event(
                "INF",
                format_args!(
                    "Listening for {} connections on {}",
                    if routes.is_gateway() {
                        "gateway"
                    } else if routes.is_leaf() {
                        "leaf"
                    } else {
                        "route"
                    },
                    address
                ),
            )
        }
    }
    log.event(
        "INF",
        format_args!(
            "Listening for client connections on {}",
            server.local_addr()
        ),
    );
    if service.is_some() {
        log.event(
            "INF",
            format_args!("Core server is ready; replicated JetStream requires a live quorum"),
        );
    } else {
        log.event("INF", format_args!("Server is ready"));
    }
    let mut terminate = false;
    let outcome = loop {
        tokio::select! {
         term=&mut signal=>{
             terminate=term;
             log.event("INF", format_args!("Initiating Shutdown..."));
             break None;
         }
         terminated=&mut server.join=>break Some(terminated.unwrap_or_else(|err| Err(err.into()))),
         ended=async {
             match service.as_mut() {
                 Some(active) => (&mut active.done).await,
                 None => std::future::pending().await,
             }
         }=>{
             timeout(REPLICA_STOP_TIMEOUT, server.shutdown())
                .await.map_err(|_| "Core shutdown timed out")??;
             ended??;
             return Err("replica backend stopped unexpectedly".into());
         }
         _=async{
          #[cfg(unix)]{reopen.recv().await;}
          #[cfg(not(unix))]std::future::pending::<()>().await;
         }=>{
          let options=server.state.lock().unwrap().cfg.log.clone();
          match log.update(&options,true){
            Ok(())=>log.event("INF",format_args!("File log re-opened")),
            Err(e)=>log.event("ERR",format_args!("Log reopen failed: {e}")),
          }
         }
         _=async{
          #[cfg(unix)]{ldm.recv().await;}
          #[cfg(not(unix))]std::future::pending::<()>().await;
         }=>server.begin_drain(),
         _=async{
          #[cfg(unix)]{hup.recv().await;}
          #[cfg(not(unix))]std::future::pending::<()>().await;
         }=>{
          if service.is_some() {
              log.event("ERR",format_args!("Reload failed: replicated JetStream requires restart"));
              continue;
          }
          let result=tokio::task::spawn_blocking(Config::parse).await?;
          match result{
           Ok(Some(cfg))=>match server.reload(Options(cfg)){
            Ok(())=>log.event("INF",format_args!("Reloaded server configuration")),
            Err(e)=>log.event("ERR",format_args!("Reload failed: {e}")),
           }
           Ok(None)=>log.event("ERR",format_args!("Reload failed")),
           Err(e)=>log.event("ERR",format_args!("Reload failed: {e}")),
          }
         }
        }
    };
    let shutdown = async move {
        match outcome {
            Some(result) => result,
            None => server.shutdown().await,
        }
    };
    if let Some(active) = service {
        // Keep the broker and control routes up for one bounded handoff.
        // Its budget is inside the existing total shutdown deadline.
        timeout(REPLICA_STOP_TIMEOUT, async {
            match before_stop(active.transfer, terminate, TRANSFER_TIMEOUT).await {
                Ok(Some(detail)) => {
                    log.event("INF", format_args!("R3 leader transfer completed {detail}"))
                }
                Err(reason) => log.event(
                    "WRN",
                    format_args!("R3 leader transfer incomplete {reason}"),
                ),
                Ok(None) => (),
            }
            let _ = active.stop.send(());
            let result = shutdown.await;
            active.done.await??;
            result
        })
        .await
        .map_err(|_| "replica shutdown timed out")??;
    } else {
        shutdown.await?;
    }
    log.event("INF", format_args!("Server Exiting.."));
    Ok(())
}
// Only SIGTERM requests an orderly leadership handoff. Preserve Ctrl-C.
async fn shutdown_signal() -> bool {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {received=term.recv()=>received.is_some(),_=tokio::signal::ctrl_c()=>false}
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        false
    }
}

#[cfg(all(test, feature = "replica-ingress"))]
mod cli_tests {
    use super::*;

    #[tokio::test]
    async fn transfer_only_runs_on_sigterm_with_a_backend() {
        let never: Transfer = Box::pin(async { panic!("polled on a different stop path") });
        let budget = Duration::from_secs(1);
        assert_eq!(before_stop(Some(never), false, budget).await, Ok(None));
        assert_eq!(before_stop(None, true, budget).await, Ok(None));

        let failed: Transfer = Box::pin(async { Err("no successor") });
        assert_eq!(
            before_stop(Some(failed), true, budget).await,
            Err("no successor")
        );
        let ready: Transfer = Box::pin(async { Ok(Some("A -> B".into())) });
        assert_eq!(
            before_stop(Some(ready), true, budget).await,
            Ok(Some("A -> B".into()))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn transfer_deadline_drops_a_stuck_attempt_before_teardown() {
        let (entered, mut started) = tokio::sync::oneshot::channel();
        let (guard, mut dropped) = tokio::sync::oneshot::channel::<()>();
        let stuck: Transfer = Box::pin(async move {
            let _guard = guard;
            entered.send(()).unwrap();
            std::future::pending().await
        });
        let start = tokio::time::Instant::now();
        let result = timeout(
            REPLICA_STOP_TIMEOUT,
            before_stop(Some(stuck), true, TRANSFER_TIMEOUT),
        )
        .await
        .expect("the transfer must not consume the entire shutdown deadline");
        assert_eq!(result, Err("deadline exceeded"));
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        assert_eq!(started.try_recv(), Ok(()));
        assert_eq!(
            dropped.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn only_serving_clustered_argv_can_return_a_launch_plan() {
        use crate::config::local_candidate::{fixture, inspect_effective, Candidate};
        use std::net::{Ipv4Addr, TcpListener};
        let root = tempfile::tempdir().unwrap();
        let listeners = [(); 4].map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
        let [p, a, b, c] = listeners.each_ref().map(|s| s.local_addr().unwrap().port());
        let (path, _) = fixture(root.path(), [a, b, c]);
        let args = vec![
            "-c".into(),
            path.display().to_string(),
            "-a".into(),
            "127.0.0.1".into(),
            "-p".into(),
            p.to_string(),
        ];
        let visits = std::cell::Cell::new(0);
        let inspect = |cfg: &mut Config, cli: &[(String, String)]| -> Result<_, Error> {
            visits.set(visits.get() + 1);
            Ok(inspect_effective(cfg, cli, root.path())?)
        };
        let mut check = args.clone();
        check.push("-t".into());
        assert!(replica_config(check.into_iter(), inspect)
            .unwrap()
            .is_none());
        assert_eq!(visits.get(), 1);
        let (_, selected) = replica_config(args.into_iter(), inspect).unwrap().unwrap();
        assert!(matches!(selected, Some(Candidate::Local { .. })));
        assert_eq!(visits.get(), 2);
        let (_, standalone) = replica_config(std::iter::empty(), inspect)
            .unwrap()
            .unwrap();
        assert!(standalone.is_none());
        assert_eq!(visits.get(), 2);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn stopped_backend_terminates_cli_and_releases_listener() {
        let (sent, addr) = tokio::sync::oneshot::channel();
        let run = run_cli_inner(Options::localhost().0, |options| async move {
            let server = Server::start(options).await?;
            sent.send(server.local_addr()).unwrap();
            let (stop, _signal) = tokio::sync::oneshot::channel();
            // Even a clean return is not a request for unreplicated fallback.
            let done = tokio::spawn(async { Ok(()) });
            Ok((
                server,
                Some(CliService {
                    stop,
                    done,
                    transfer: None,
                }),
            ))
        });
        let err = timeout(Duration::from_secs(5), run)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(err.to_string(), "replica backend stopped unexpectedly");
        let _rebound = TcpListener::bind(addr.await.unwrap()).await.unwrap();
    }
}
