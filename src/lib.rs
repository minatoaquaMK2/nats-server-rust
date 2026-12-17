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
        #[cfg(feature = "replica-ingress")] handler: Option<replica_ingress::Handler>,
    ) -> Result<Self, Error> {
        let mut cfg = options.0;
        cfg.validate()?;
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
        let mut broker = Broker::new(cfg, nkeys::KeyPair::new_server().public_key())?;
        #[cfg(feature = "replica-ingress")]
        let replica = handler.map(|h| {
            let (tx, rx) = mpsc::channel(32);
            broker.replica = Some(tx);
            (rx, h)
        });
        let mqtt_listener = mqtt_server::Listener::bind(&broker.cfg).await?;
        let mqtt = mqtt_listener.as_ref().map(|m| m.local_addr()).transpose()?;
        let (tx, mut inbound) = mpsc::unbounded_channel();
        if let Some(mut cluster) = broker.cfg.cluster.clone() {
            cluster.server_id = broker.id.clone();
            cluster.server_name = broker.name.clone();
            broker.routes = Some(
                Routes::start_with_reports(
                    cluster,
                    tx,
                    addr,
                    broker.cfg.route_options.clone(),
                    Some(broker.dial_reporter.clone()),
                )
                .await?,
            );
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
                tasks.spawn(replica_ingress::serve(rx, handler, shared.clone()));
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
/// CLI-only signal handling. No signal is registered by Server::start.
pub async fn run_cli() -> Result<(), Error> {
    let Some(cfg) = Config::parse()? else {
        return Ok(());
    };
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
    let mut server = Server::start(Options(cfg)).await?;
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
    log.event("INF", format_args!("Server is ready"));
    let signal = shutdown_signal();
    tokio::pin!(signal);
    loop {
        tokio::select! {
         _=&mut signal=>break,
         terminated=&mut server.join=>return terminated?,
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
    }
    log.event("INF", format_args!("Initiating Shutdown..."));
    server.shutdown().await?;
    log.event("INF", format_args!("Server Exiting.."));
    Ok(())
}
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
