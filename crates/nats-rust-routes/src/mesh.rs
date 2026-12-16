//! Ordinary unpooled route discovery for isolated, trusted loopback clusters.
//!
//! A newly accepted route is announced to existing routes. A spoke can learn a
//! second spoke from its configured seed; once joined, their direct connection
//! is independent of that seed. Publications are never relayed via a third peer.
use super::{
    bad, exchange, stopped, wire, Frame, Inner, Link, ServerConfig, State, HANDSHAKE, RETRY,
};
use bytes::Bytes;
use serde_json::{json, Value};
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::TcpStream,
    time::{sleep, timeout},
};

// NATS route.go gossip values. Disabled prevents recursive announcements, not
// the direct connection from a spoke to the advertised endpoint.
const DEFAULT: u8 = 0;
const DISABLED: u8 = 1;
const OVERRIDE: u8 = 2;
const MAX_PENDING: usize = 32;

#[derive(Debug)]
pub(super) struct Announcement {
    id: String,
    name: String,
    addr: SocketAddr,
    mode: u8,
}

impl Announcement {
    /// Build a normalized hint solely from the validated greeting. Ignore
    /// advertised addresses other than the numeric IP of the TCP peer.
    pub(super) fn from_info(info: &Value, peer: SocketAddr) -> Option<Self> {
        let port = u16::try_from(info["port"].as_u64()?).ok()?;
        let addr = SocketAddr::new(peer.ip(), port);
        let host = info["host"].as_str()?.parse::<std::net::IpAddr>().ok()?;
        if !peer.ip().is_loopback() || host != peer.ip() || port < 1024 {
            return None;
        }
        if let Some(field) = info.get("ip") {
            let url = field.as_str()?.strip_prefix("nats-route://")?;
            let dest = url
                .strip_suffix('/')
                .unwrap_or(url)
                .parse::<SocketAddr>()
                .ok()?;
            if dest != addr {
                return None;
            }
        }
        let mode = match info.get("gossip_mode") {
            None => DEFAULT,
            Some(value) => u8::try_from(value.as_u64()?).ok()?,
        };
        let name = info["server_name"].as_str()?;
        if mode > OVERRIDE || name.is_empty() {
            return None;
        }
        Some(Self {
            id: info["server_id"].as_str()?.to_owned(),
            name: name.to_owned(),
            addr,
            mode,
        })
    }

    /// Control-plane only. Never reflect an arbitrary INFO, credentials,
    /// nonces, unknown capabilities or caller-provided URLs to a third server.
    fn encode(&self, cluster: &str, mode: u8) -> Bytes {
        let info = json!({
            "server_id":self.id, "server_name":self.name, "cluster":cluster,
            "ip":format!("nats-route://{}/",self.addr), "host":self.addr.ip().to_string(),
            "port":self.addr.port(), "headers":true, "proto":2, "gossip_mode":mode,
            "compression":"off"
        });
        format!("INFO {info}\r\n").into()
    }

    pub(super) fn announce(
        &self,
        state: &State,
        config: &ServerConfig,
        dialed: bool,
        configured: bool,
    ) {
        if self.mode == DISABLED || dialed && !configured {
            return;
        }
        for peer in state.peers.values() {
            if peer.id == self.id || peer.addr.ip() != self.addr.ip() {
                continue;
            }
            let mode = if configured || peer.configured {
                OVERRIDE
            } else {
                DISABLED
            };
            peer.send(self.encode(&config.cluster_name, mode));
        }
    }
}

/// Follow only a configured seed's hints, never a leaf, gateway or arbitrary
/// inbound connection. Limit outstanding work and deduplicate both ID and URL.
pub(super) fn discover(inner: &Arc<Inner>, state: &mut State, source: &str, info: &Value) {
    let Some(peer) = state.peers.get(source).filter(|p| p.configured) else {
        return;
    };
    if !info["ip"].is_string() || wire::validate_handshake(&inner.config, info, false).is_err() {
        return;
    }
    let Some(hint) = Announcement::from_info(info, peer.addr) else {
        return;
    };
    if hint.addr.ip() != inner.config.listen.ip()
        || hint.addr == inner.config.listen
        || inner.config.seeds.contains(&hint.addr)
        || state.peers.contains_key(&hint.id)
        || state.peers.values().any(|peer| peer.name == hint.name)
        || state.pending_routes.len() >= MAX_PENDING
        || state.pending_routes.contains_key(&hint.id)
        || state.pending_routes.values().any(|addr| *addr == hint.addr)
    {
        return;
    }
    state.pending_routes.insert(hint.id.clone(), hint.addr);
    let inner = inner.clone();
    let mut shutdown = inner.stop.clone();
    tokio::spawn(async move {
        let mut reservation = Reservation {
            inner: inner.clone(),
            id: Some(hint.id.clone()),
        };
        tokio::select! {
            _ = stopped(&mut shutdown) => (),
            _ = async {
                for attempt in 0..3 {
                    if attempt > 0 {
                        sleep(RETRY).await;
                    }
                    if inner.state().peers.contains_key(&hint.id) {
                        break;
                    }
                    if let Ok(Ok(link)) = timeout(HANDSHAKE, open(&inner, &hint)).await {
                        // exchange registers the peer before its first suspension.
                        reservation.release();
                        let _ = exchange(link, inner.clone()).await;
                        break;
                    }
                }
            } => (),
        }
    });
}

struct Reservation {
    inner: Arc<Inner>,
    id: Option<String>,
}
impl Reservation {
    fn release(&mut self) {
        if let Some(id) = self.id.take() {
            self.inner.state().pending_routes.remove(&id);
        }
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.release();
    }
}

/// The listener speaks first. Before sending any bytes, verify the newly
/// connected route independently against the identity and endpoint from the
/// seed, including cluster, server ID, name, peer IP and advertised port.
async fn open(inner: &Inner, hint: &Announcement) -> io::Result<Link> {
    let stream = TcpStream::connect(hint.addr).await?;
    stream.set_nodelay(true)?;
    let addr = stream.peer_addr()?;
    let (read, mut writer) = stream.into_split();
    let mut reader = BufReader::new(read);
    let Frame::Info(info) = wire::read(&mut reader, 0, inner.protocol).await? else {
        return Err(bad("expected route INFO"));
    };
    let id = wire::validate_handshake(&inner.config, &info, false)?;
    let peer = Announcement::from_info(&info, addr).ok_or_else(|| bad("missing route identity"))?;
    if id != hint.id || hint.name != peer.name || addr != hint.addr || peer.addr != hint.addr {
        return Err(bad("route identity mismatch"));
    }
    writer
        .write_all(&wire::greeting(
            &inner.config,
            true,
            inner.local_client.as_deref(),
            hint.mode,
        ))
        .await?;
    Ok(Link {
        reader,
        writer,
        addr,
        dialed: true,
        id,
        name: peer.name.clone(),
        client_urls: wire::client_urls(&info),
        gateway: String::new(),
        reverse: None,
        announcement: None,
    })
}
