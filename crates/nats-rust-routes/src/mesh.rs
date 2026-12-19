//! Shared and dedicated route discovery for isolated, trusted loopback clusters.
//!
//! A newly accepted route is announced to existing routes. A spoke can learn a
//! second spoke from its configured seed; once joined, their direct connection
//! is independent of that seed. Publications are never relayed via a third peer.
use super::{
    bad, exchange, stopped, wire, DialAttempt, Frame, Inner, Lane, Link, ServerConfig, State,
    HANDSHAKE, RETRY,
};
use bytes::Bytes;
use serde_json::{json, Value};
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{
    io::AsyncWriteExt,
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
    pub(super) addr: SocketAddr,
    #[cfg(feature = "private-routes")]
    pub(super) client_offer: Option<SocketAddr>,
    mode: u8,
    remote_size: usize,
}

impl Announcement {
    /// Build a normalized hint solely from the validated greeting. Ignore
    /// advertised addresses other than the numeric IP of the TCP peer.
    fn from_info(info: &Value, peer: SocketAddr) -> Option<Self> {
        Self::from_greeting(info, peer, false)
    }

    pub(super) fn from_greeting(info: &Value, peer: SocketAddr, private_tls: bool) -> Option<Self> {
        let port = u16::try_from(info["port"].as_u64()?).ok()?;
        let addr = SocketAddr::new(peer.ip(), port);
        let host = info["host"].as_str()?.parse::<std::net::IpAddr>().ok()?;
        let allowed = if private_tls {
            matches!(peer.ip(), std::net::IpAddr::V4(v4) if v4.is_private())
        } else {
            peer.ip().is_loopback()
        };
        if !allowed || host != peer.ip() || port < 1024 {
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
            // A direct TLS peer can opt in. The address must also match the
            // operator's roster after authentication. Never gossip the offer.
            #[cfg(feature = "private-routes")]
            client_offer: if private_tls && info.get("connect_urls").is_some() {
                let [value] = info["connect_urls"].as_array()?.as_slice() else {
                    return None;
                };
                let raw = value.as_str()?;
                let client = raw.parse::<SocketAddr>().ok()?;
                if raw != client.to_string()
                    || client.ip() != addr.ip()
                    || client == addr
                    || client.port() < 1024
                {
                    return None;
                }
                Some(client)
            } else {
                None
            },
            mode,
            remote_size: info["route_pool_size"].as_u64().unwrap_or_default() as usize,
        })
    }

    /// Control-plane only. Never reflect an arbitrary INFO, credentials,
    /// nonces, unknown capabilities or caller-provided URLs to a third server.
    fn encode(&self, cluster: &str, mode: u8, lane: &Lane) -> Bytes {
        let mut info = json!({
            "server_id":self.id, "server_name":self.name, "cluster":cluster,
            "ip":format!("nats-route://{}/",self.addr), "host":self.addr.ip().to_string(),
            "port":self.addr.port(), "headers":true, "proto":2, "gossip_mode":mode,
            "compression":"off"
        });
        lane.add_info(&mut info);
        if self.remote_size > 0 {
            info["route_pool_size"] = json!(self.remote_size);
        }
        format!("INFO {info}\r\n").into()
    }

    pub(super) fn announce(
        &self,
        state: &State,
        config: &ServerConfig,
        lane: &Lane,
        dialed: bool,
        configured: bool,
    ) {
        if self.mode == DISABLED || dialed && !configured {
            return;
        }
        // Activate discovery on one control lane per peer. Dedicated sockets
        // can register before shared lane zero; defer their announcements
        // until that lane exists, then include them in its snapshot.
        let mut hints = vec![lane];
        match lane {
            Lane::Shared { slot: 0, .. } => {
                hints.extend(
                    state
                        .peers
                        .values()
                        .filter(|p| p.id == self.id && p.lane.account().is_some())
                        .map(|p| &p.lane),
                );
            }
            Lane::Shared { .. } => return,
            Lane::Dedicated { size, .. } => {
                let primary = Lane::Shared {
                    size: *size,
                    slot: 0,
                };
                if !state.peers.contains_key(&primary.key(&self.id)) {
                    return;
                }
            }
            Lane::Legacy => (),
        }
        for peer in state.peers.values() {
            if peer.id == self.id
                || peer.addr.ip() != self.addr.ip()
                || !matches!(peer.lane, Lane::Legacy | Lane::Shared { slot: 0, .. })
            {
                continue;
            }
            let mode = if configured || peer.configured {
                OVERRIDE
            } else {
                DISABLED
            };
            for hint in &hints {
                peer.send(self.encode(&config.cluster_name, mode, hint));
            }
        }
    }
}

/// Follow only a configured seed's hints, never a leaf, gateway or arbitrary
/// inbound connection. Limit outstanding work and deduplicate both ID and URL.
pub(super) fn discover(inner: &Arc<Inner>, state: &mut State, source: &str, info: &Value) {
    if inner.control.is_some() {
        return;
    }
    let Some(peer) = state.peers.get(source).filter(|p| p.configured) else {
        return;
    };
    if !info["ip"].is_string()
        || wire::validate_handshake(&state.live_config(&inner.config), info, false).is_err()
    {
        return;
    }
    let Some(hint) = Announcement::from_info(info, peer.addr) else {
        return;
    };
    if hint.addr.ip() != inner.config.listen.ip()
        || hint.addr == inner.config.listen
        || inner.config.seeds.contains(&hint.addr)
        || state
            .peers
            .values()
            .any(|peer| (peer.name == hint.name) != (peer.id == hint.id))
    {
        return;
    }
    // A pending pool may have siblings on the same server. Deduplicate each
    // physical lane while retaining the one-address-per-identity restriction.
    let mut hosts = std::collections::BTreeSet::new();
    for (key, addr) in &state.pending_routes {
        let id = key.split('\0').next().unwrap_or_default();
        if (id == hint.id) != (*addr == hint.addr) {
            return;
        }
        hosts.insert(*addr);
    }
    if !hosts.contains(&hint.addr) && hosts.len() >= MAX_PENDING {
        return;
    }
    let Ok(lane) = inner
        .options
        .resolve_lane(&inner.options.listener_lane(), false, info)
    else {
        return;
    };
    let hint = Arc::new(hint);
    if let Lane::Shared { size, .. } = lane {
        for slot in 0..size.max(hint.remote_size) {
            request(inner, state, hint.clone(), Lane::Shared { size, slot });
        }
    } else {
        request(inner, state, hint, lane);
    }
}

fn request(inner: &Arc<Inner>, state: &mut State, hint: Arc<Announcement>, lane: Lane) {
    let key = lane.key(&hint.id);
    if state.peers.contains_key(&key) || state.pending_routes.contains_key(&key) {
        return;
    }
    state.pending_routes.insert(key.clone(), hint.addr);
    let inner = inner.clone();
    let mut shutdown = inner.stop.clone();
    tokio::spawn(async move {
        let mut reservation = Reservation {
            inner: inner.clone(),
            id: Some(key.clone()),
        };
        tokio::select! {
            _ = stopped(&mut shutdown) => (),
            _ = async {
                let mut attempts = DialAttempt::default();
                for attempt in 0..=inner.options.connect_retries.max(0) {
                    if attempt > 0 {
                        sleep(RETRY).await;
                    }
                    let Ok(permit)=inner.implicit_dials.acquire().await else {break;};
                    if inner.state().peers.contains_key(&key) {
                        break;
                    }
                    let connected=timeout(HANDSHAKE, open(&inner, &hint,&lane,&mut attempts)).await;
                    drop(permit);
                    if let Ok(Ok(link)) = connected {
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
async fn open(
    inner: &Inner,
    hint: &Announcement,
    lane: &Lane,
    attempts: &mut DialAttempt,
) -> io::Result<Link> {
    let outcome = TcpStream::connect(hint.addr).await;
    inner.observe_dial(hint.addr, attempts, &outcome);
    let stream = outcome?;
    stream.set_nodelay(true)?;
    let addr = stream.peer_addr()?;
    let (mut reader, mut writer) = super::plain_parts(stream);
    let Frame::Info(info) = wire::read(&mut reader, 0, inner.protocol).await? else {
        return Err(bad("expected route INFO"));
    };
    let id = wire::validate_handshake(&inner.state().live_config(&inner.config), &info, false)?;
    if inner.options.resolve_lane(lane, true, &info)? != *lane {
        return Err(bad("discovered lane changed"));
    }
    let peer = Announcement::from_info(&info, addr).ok_or_else(|| bad("missing route identity"))?;
    if id != hint.id || hint.name != peer.name || addr != hint.addr || peer.addr != hint.addr {
        return Err(bad("route identity mismatch"));
    }
    writer
        .write_all(&inner.greeting(true, hint.mode, lane))
        .await?;
    Ok(Link {
        lane: lane.clone(),
        remote_size: peer.remote_size,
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
#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "private-routes")]
    #[test]
    fn client_discovery_rejects_ambiguous_or_non_client_private_offers() {
        let peer = "10.77.0.22:41000".parse().unwrap();
        let mut info = json!({"host":"10.77.0.22","port":6222,
            "server_name":"B","server_id":"peer"});
        assert!(Announcement::from_greeting(&info, peer, true).is_some());
        info["connect_urls"] = json!(["10.77.0.22:4222"]);
        assert!(Announcement::from_greeting(&info, peer, true).is_some());
        assert!(wire::client_urls(&info).is_empty());
        for urls in [
            json!(["10.77.0.22:6222"]),
            json!(["10.77.0.22:443"]),
            json!(["10.77.0.22:04222"]),
            json!(["10.77.0.33:4222"]),
            json!(["10.77.0.22:4222", "10.77.0.22:4222"]),
            json!(["127.0.0.1:4222"]),
            json!(["node.test:4222"]),
            json!("10.77.0.22:4222"),
            json!([]),
            json!(null),
        ] {
            info["connect_urls"] = urls;
            assert!(
                Announcement::from_greeting(&info, peer, true).is_none(),
                "accepted a non-client offer: {}",
                info["connect_urls"]
            );
        }
    }

    #[test]
    fn direct_private_greetings_do_not_enable_seed_discovery() {
        let greeting = |ip: &str| {
            json!({"host":ip, "port":6222, "ip":format!("nats-route://{ip}:6222/"),
                "server_name":"B", "server_id":"peer"})
        };
        let peer = "10.77.0.22:40722".parse().unwrap();
        let info = greeting("10.77.0.22");
        assert!(Announcement::from_info(&info, peer).is_none());
        assert_eq!(
            Announcement::from_greeting(&info, peer, true).unwrap().addr,
            "10.77.0.22:6222".parse().unwrap()
        );
        assert!(Announcement::from_greeting(&greeting("10.77.0.33"), peer, true).is_none());
        let mut changed = info;
        changed["port"] = json!(6223);
        assert!(Announcement::from_greeting(&changed, peer, true).is_none());
        for host in ["127.0.0.1", "192.0.2.1"] {
            let tcp = format!("{host}:40722").parse().unwrap();
            assert!(
                Announcement::from_greeting(&greeting(host), tcp, true).is_none(),
                "private greeting selected an address outside the private profile"
            );
            assert_eq!(
                Announcement::from_info(&greeting(host), tcp).is_some(),
                host == "127.0.0.1"
            );
        }
    }
}
