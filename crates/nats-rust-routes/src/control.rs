// SPDX-License-Identifier: Apache-2.0
//! A bounded, explicitly opted-in replication channel over real NATS routes.
//!
//! This Rust-only extension uses one unpooled TCP route for both ordinary Core
//! traffic and authenticated server-to-server $SYS RMSGs; no second listener,
//! client subscriptions, implicit voters, or relaying. The participant list is
//! fixed by the host, *never* inferred from seeds, discovery or live peer count.
//! The signatures cover control payloads. Provisioned private routes additionally
//! require mutual TLS and pinned leaf certificates before exchanging any data.
use super::{
    bad, wire, DialReporter, Frame, Lane, Link, Protocol, Publication, RouteOptions, Routes,
    ServerConfig,
};
use bytes::Bytes;
use nkeys::{KeyPair, KeyPairType};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{io::AsyncWriteExt, sync::mpsc};

const SUBJECT: &str = "$JS.RUST.CTRL.V1";
const ACCOUNT: &str = "$SYS";
const OVERHEAD: usize = 8 + 64;
pub(super) const MAX_WIRE: usize = 3 * 1024 * 1024 + OVERHEAD;
const LIMIT: usize = 32;

pub(super) fn reserved(p: &Publication) -> bool {
    p.account == ACCOUNT && p.subject == SUBJECT
}

fn frame(payload: Bytes) -> io::Result<Bytes> {
    wire::message(
        &Publication {
            account: ACCOUNT.into(),
            subject: SUBJECT.into(),
            payload,
            ..Publication::default()
        },
        &[],
        Protocol::Route,
        false,
    )
}

fn ordinary_envelope(p: &Publication) -> bool {
    reserved(p) && p.headers.is_empty() && p.reply.is_none() && p.queues.is_empty()
}

/// A server identity and its declared route listener. The public
/// server NKey identifies the peer, not its ephemeral TCP source port.
pub struct ControlMember {
    pub name: String,
    pub listen: SocketAddr,
    pub server_id: String,
}

/// Only sign domain-separated control digests. A leased owner-local key
/// stays in its catalog and never needs to export its private seed.
pub trait ControlSigner: Send + Sync {
    fn public_key(&self) -> String;
    fn sign_control(&self, digest: &[u8; 32]) -> io::Result<Vec<u8>>;
}

impl ControlSigner for KeyPair {
    fn public_key(&self) -> String {
        KeyPair::public_key(self)
    }

    fn sign_control(&self, digest: &[u8; 32]) -> io::Result<Vec<u8>> {
        self.sign(digest)
            .map_err(|_| bad("local signing key required"))
    }
}

/// An independent, explicit three-voter manifest, including this node.
/// No seed path or secret bytes are serialized onto the wire.
pub struct ControlPins<S: ?Sized = KeyPair> {
    pub own: Arc<S>,
    pub group: String,
    pub members: [ControlMember; 3],
}

impl From<ControlPins> for ControlPins<dyn ControlSigner> {
    fn from(pins: ControlPins) -> Self {
        Self {
            own: pins.own,
            group: pins.group,
            members: pins.members,
        }
    }
}

enum Transport {
    Loopback,
    #[cfg(feature = "private-routes")]
    Private(super::PrivateRoutes),
}

impl Transport {
    fn contains(&self, addr: SocketAddr) -> bool {
        match self {
            Self::Loopback => addr.ip().is_loopback(),
            #[cfg(feature = "private-routes")]
            Self::Private(tls) => tls.contains(addr),
        }
    }
}

pub(super) struct Plane {
    transport: Transport,
    own: Arc<dyn ControlSigner>,
    local: String,
    context: [u8; 32],
    peers: BTreeMap<String, (KeyPair, String, SocketAddr)>,
    pub(super) inbound: mpsc::Sender<ControlPacket>,
}

/// A capability for one *local generation* of a directly connected peer.
/// Re-resolve the id for a new request after reconnect. Never retarget a
/// response to a replacement connection, even if its server ID is the same.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ControlPeer {
    pub(super) server_id: String,
    pub(super) generation: u64,
    binding: [u8; 32],
}
impl ControlPeer {
    pub fn server_id(&self) -> &str {
        &self.server_id
    }
}

pub struct ControlPacket {
    pub from: ControlPeer,
    pub payload: Bytes,
}

/// Only the backend owns this handle; normal subscriptions use Routes.
pub struct ControlChannel {
    pub routes: Routes,
    pub inbox: mpsc::Receiver<ControlPacket>,
}

impl Routes {
    /// Start the fixed, mutually authenticated variant of protocol-2 routes.
    /// Normal start, leaf and gateway constructors never enable this extension.
    pub async fn start_controlled(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        pins: ControlPins,
        reporter: Option<Arc<DialReporter>>,
    ) -> io::Result<ControlChannel> {
        Self::controlled(
            config,
            inbound,
            pins.into(),
            reporter,
            super::ListenerMode::Bind,
            Transport::Loopback,
        )
        .await
    }

    /// Adopt the sole owner of an already-bound route listener. No competing
    /// accept loop may remain. The endpoint must match the signed profile.
    pub async fn start_controlled_prebound(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        pins: impl Into<ControlPins<dyn ControlSigner>>,
        reporter: Option<Arc<DialReporter>>,
        listener: std::net::TcpListener,
    ) -> io::Result<ControlChannel> {
        Self::controlled(
            config,
            inbound,
            pins.into(),
            reporter,
            super::ListenerMode::Prebound(listener),
            Transport::Loopback,
        )
        .await
    }

    /// The only non-loopback route constructor. The caller has already
    /// validated the operator's roster and bound its exact local listener.
    #[cfg(feature = "private-routes")]
    pub async fn start_private_prebound(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        pins: ControlPins<dyn ControlSigner>,
        reporter: Option<Arc<DialReporter>>,
        listener: std::net::TcpListener,
        tls: super::PrivateRoutes,
    ) -> io::Result<ControlChannel> {
        Self::controlled(
            config,
            inbound,
            pins,
            reporter,
            super::ListenerMode::Prebound(listener),
            Transport::Private(tls),
        )
        .await
    }

    async fn controlled(
        config: ServerConfig,
        inbound: mpsc::UnboundedSender<Publication>,
        pins: ControlPins<dyn ControlSigner>,
        reporter: Option<Arc<DialReporter>>,
        listener: super::ListenerMode,
        transport: Transport,
    ) -> io::Result<ControlChannel> {
        let (tx, inbox) = mpsc::channel(LIMIT);
        let plane = Plane::new(&config, pins, tx, transport)?;
        let local_client = match &plane.transport {
            Transport::Loopback => None,
            #[cfg(feature = "private-routes")]
            Transport::Private(tls) => tls.clients.local(config.listen),
        };
        let opts = RouteOptions {
            no_advertise: local_client.is_none(),
            ..Default::default()
        };
        let routes = Self::bind(
            config,
            inbound,
            Protocol::Route,
            listener,
            local_client,
            None,
            (opts, reporter, Some(plane)),
        )
        .await?;
        Ok(ControlChannel { routes, inbox })
    }

    pub fn control_peer(&self, server_id: &str) -> Option<ControlPeer> {
        let state = self.0.inner.state();
        let peer = state.peers.get(server_id)?;
        Some(peer.control.as_ref()?.peer_id(server_id, peer.generation))
    }

    /// Enqueue exactly once on the selected connection. Success is *only*
    /// writer admission: not a receipt, a committed command, or a quorum.
    pub fn send_control(&self, to: &ControlPeer, data: &[u8]) -> io::Result<()> {
        if data.is_empty() || data.len() > MAX_WIRE - OVERHEAD {
            return Err(bad("invalid control payload size"));
        }
        let inner = &self.0.inner;
        let gone = || io::Error::from(io::ErrorKind::NotConnected);
        let session = {
            let state = inner.state();
            state
                .peers
                .get(&to.server_id)
                .filter(|peer| peer.generation == to.generation)
                .and_then(|peer| peer.control.clone())
                .filter(|s| s.tx == to.binding)
                .ok_or_else(gone)?
        };
        // Serialize only writers for this session. Never sign or verify under
        // the global route-state lock or while a broker callback owns it.
        let mut last = session
            .sent
            .lock()
            .map_err(|_| bad("control writer stopped"))?;
        let serial = last
            .checked_add(1)
            .ok_or_else(|| bad("control sequence exhausted"))?;
        let packet = session.seal(serial, data)?;
        let state = inner.state();
        let peer = state
            .peers
            .get(&to.server_id)
            .filter(|peer| peer.generation == to.generation)
            .ok_or_else(gone)?;
        if !peer.send(packet) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        *last = serial;
        Ok(())
    }
}

impl Plane {
    pub(super) fn private(&self) -> bool {
        !matches!(self.transport, Transport::Loopback)
    }

    pub(super) fn accepts(&self, addr: SocketAddr) -> bool {
        match &self.transport {
            Transport::Loopback => addr.ip().is_loopback(),
            #[cfg(feature = "private-routes")]
            Transport::Private(tls) => tls.accepts(addr),
        }
    }

    #[cfg(feature = "private-routes")]
    pub(super) fn tls(&self) -> Option<&super::PrivateRoutes> {
        match &self.transport {
            Transport::Loopback => None,
            Transport::Private(tls) => Some(tls),
        }
    }

    fn new(
        cfg: &ServerConfig,
        pins: ControlPins<dyn ControlSigner>,
        inbound: mpsc::Sender<ControlPacket>,
        transport: Transport,
    ) -> io::Result<Self> {
        if !wire::token(&cfg.cluster_name)
            || pins.group.is_empty()
            || pins.group.len() > 16 * 1024
            || pins.own.public_key() != cfg.server_id
        {
            return Err(bad("invalid control namespace or local key"));
        }
        let mut peers = BTreeMap::new();
        let mut names = BTreeSet::new();
        let mut endpoints = BTreeSet::new();
        for p in pins.members {
            let key = KeyPair::from_public_key(&p.server_id).map_err(|_| bad("bad control pin"))?;
            if key.key_pair_type() != KeyPairType::Server
                || key.public_key() != p.server_id
                || !wire::token(&p.name)
                || !transport.contains(p.listen)
                || p.listen.port() < 1024
                || !names.insert(p.name.clone())
                || !endpoints.insert(p.listen)
                || peers.insert(p.server_id, (key, p.name, p.listen)).is_some()
            {
                return Err(bad(
                    "control members require unique server names, keys and local addresses",
                ));
            }
        }
        if !peers
            .get(&cfg.server_id)
            .is_some_and(|(_, name, addr)| name == &cfg.server_name && *addr == cfg.listen)
            || cfg
                .seeds
                .iter()
                .any(|s| !endpoints.contains(s) || *s == cfg.listen)
        {
            return Err(bad("route identity or seed outside pinned control group"));
        }
        // All pins above (including our own) must be canonical server keys.
        // Check possession even when the signer is an opaque capability.
        let challenge = Sha256::digest(b"nats-rust/route-control/private-key-check/v1").into();
        let signature = pins.own.sign_control(&challenge)?;
        peers[&cfg.server_id]
            .0
            .verify(&challenge, &signature)
            .map_err(|_| bad("local signing key does not match control pin"))?;
        let canonical: Vec<_> = peers
            .iter()
            .map(|(id, (_, name, addr))| (id, name, addr))
            .collect();
        let namespace = serde_json::to_vec(&(
            "nats-rust/route-control/v1",
            &cfg.cluster_name,
            &pins.group,
            canonical,
        ))?;
        Ok(Self {
            transport,
            own: pins.own,
            local: cfg.server_id.clone(),
            context: Sha256::digest(namespace).into(),
            peers,
            inbound,
        })
    }

    pub(super) async fn authenticate(&self, link: &mut Link) -> io::Result<Session> {
        let (peer, name, addr) = self
            .peers
            .get(&link.id)
            .ok_or_else(|| bad("unknown control peer"))?;
        if link.id == self.local
            || name != &link.name
            || link.lane != Lane::Legacy
            || link.remote_size != 0
            || !link.client_urls.is_empty()
            || !link
                .announcement
                .as_ref()
                .is_some_and(|hint| hint.addr == *addr)
            || (link.dialed && link.addr != *addr)
        {
            return Err(bad("control peer route identity mismatch"));
        }
        let ours: [u8; 32] = rand::random();
        let theirs = exchange(link, &ours, 32).await?;
        let binding = |src: &str, dst: &str, first: &[u8], second: &[u8]| -> [u8; 32] {
            // Canonical server public keys and nonces have fixed lengths.
            Sha256::new()
                .chain_update(self.context)
                .chain_update(src)
                .chain_update(dst)
                .chain_update(first)
                .chain_update(second)
                .finalize()
                .into()
        };
        let tx = binding(&self.local, &link.id, &ours, &theirs);
        let rx = binding(&link.id, &self.local, &theirs, &ours);
        let proof = self
            .own
            .sign_control(&tx)
            .map_err(|_| bad("cannot sign route proof"))?;
        let remote_proof = exchange(link, &proof, 64).await?;
        peer.verify(&rx, &remote_proof)
            .map_err(|_| bad("invalid route proof"))?;
        // Only after mTLS, the deployment-bound NKey proof and the exact
        // route identity checks above. The generic URL list stayed empty.
        #[cfg(feature = "private-routes")]
        if let Some(tls) = self.tls() {
            let offer = link
                .announcement
                .as_ref()
                .and_then(|hint| hint.client_offer);
            link.client_urls = tls.clients.peer(*addr, offer)?;
        }
        Ok(Session {
            own: self.own.clone(),
            peer: peer.clone(),
            tx,
            rx,
            sent: Mutex::new(0),
        })
    }
}

async fn exchange(link: &mut Link, out: &[u8], expected: usize) -> io::Result<Bytes> {
    link.writer
        .write_all(&frame(Bytes::copy_from_slice(out))?)
        .await?;
    link.writer.flush().await?;
    match wire::read(&mut link.reader, expected, Protocol::Route).await? {
        Frame::Message(p) if ordinary_envelope(&p) && p.payload.len() == expected => Ok(p.payload),
        _ => Err(bad("expected control handshake")),
    }
}

pub(super) struct Session {
    own: Arc<dyn ControlSigner>,
    peer: KeyPair,
    tx: [u8; 32],
    rx: [u8; 32],
    sent: Mutex<u64>,
}

fn digest(binding: &[u8; 32], serial: u64, payload: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"nats-rust/route-control/packet/v1")
        .chain_update(binding)
        .chain_update(serial.to_be_bytes())
        .chain_update(payload)
        .finalize()
        .into()
}

impl Session {
    pub(super) fn peer_id(&self, id: &str, generation: u64) -> ControlPeer {
        ControlPeer {
            server_id: id.into(),
            generation,
            binding: self.tx,
        }
    }
    fn seal(&self, serial: u64, data: &[u8]) -> io::Result<Bytes> {
        let sig = self
            .own
            .sign_control(&digest(&self.tx, serial, data))
            .map_err(|_| bad("failed to sign control message"))?;
        let mut buf = Vec::with_capacity(OVERHEAD + data.len());
        buf.extend_from_slice(&serial.to_be_bytes());
        buf.extend_from_slice(&sig);
        buf.extend_from_slice(data);
        frame(buf.into())
    }

    pub(super) fn open(&self, p: &Publication, last: &mut u64) -> io::Result<Bytes> {
        if !ordinary_envelope(p) || p.payload.len() <= OVERHEAD || p.payload.len() > MAX_WIRE {
            return Err(bad("invalid control envelope"));
        }
        let serial = u64::from_be_bytes(p.payload[..8].try_into().unwrap());
        if last.checked_add(1) != Some(serial) {
            return Err(bad("nonconsecutive control frame"));
        }
        let data = p.payload.slice(OVERHEAD..);
        self.peer
            .verify(&digest(&self.rx, serial, &data), &p.payload[8..OVERHEAD])
            .map_err(|_| bad("invalid control signature"))?;
        *last = serial;
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn signed_frames_bound_to_direction_session_and_exact_order() {
        let local = Arc::new(KeyPair::new_server());
        let remote = Arc::new(KeyPair::new_server());
        let tx = Session {
            own: local.clone(),
            peer: (*remote).clone(),
            tx: [1; 32],
            rx: [2; 32],
            sent: Mutex::new(0),
        };
        let mut rx = Session {
            own: remote,
            peer: (*local).clone(),
            tx: [2; 32],
            rx: [1; 32],
            sent: Mutex::new(0),
        };
        let sealed = tx.seal(1, b"first\0message").unwrap();
        let Frame::Message(original) = wire::read(&mut &sealed[..], MAX_WIRE, Protocol::Route)
            .await
            .unwrap()
        else {
            panic!()
        };
        let mut last = 0;
        let mut altered = original.clone();
        let mut raw = altered.payload.to_vec();
        raw[OVERHEAD] ^= 1;
        altered.payload = raw.into();
        assert!(rx.open(&altered, &mut last).is_err());
        let mut changed = original.clone();
        changed.reply = Some("test".into());
        assert!(rx.open(&changed, &mut last).is_err());
        assert!(tx.open(&original, &mut last).is_err());
        rx.rx = [3; 32];
        assert!(rx.open(&original, &mut last).is_err());
        rx.rx = [1; 32];
        assert_eq!(last, 0);
        assert_eq!(
            rx.open(&original, &mut last).unwrap().as_ref(),
            b"first\0message"
        );
        assert!(rx.open(&original, &mut last).is_err());
        assert_eq!(last, 1);
    }
}
