// SPDX-License-Identifier: Apache-2.0
//! Owner-local proof of possession over an existing direct route socket.
//! This module never binds, dials, advertises a server or grants a vote.
use crate::{err, private, Fence, IdentityLease, LockedDir, OwnerCatalog, State};
use nkeys::KeyPair;
use rustix::event::{poll, PollFd, PollFlags, Timespec};
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream},
    time::{Duration, Instant},
};

const LIFETIME: Duration = Duration::from_secs(10);
const DOMAIN: &str = "nats-local-owner/direct-witness/v1";

/// A random challenge; no peer-supplied names, keys, roles or endpoints.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    nonce: [u8; 32],
}

/// Fixed-size wire fields. The surrounding route parser must cap frame bytes.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proof {
    first: [u8; 32],
    second: [u8; 32],
}

struct Link<'a> {
    local: &'a IdentityLease,
    listener: &'a TcpListener,
    socket: &'a TcpStream,
    peer: Fence,
    source: SocketAddrV4,
    outbound: bool,
    started: Instant,
}
impl Link<'_> {
    fn check(&self) -> io::Result<()> {
        let destination = if self.outbound {
            self.peer.listen
        } else {
            self.local.listen().port()
        };
        let dst = SocketAddrV4::new(Ipv4Addr::LOCALHOST, destination);
        let (us, them) = if self.outbound {
            (self.source, dst)
        } else {
            (dst, self.source)
        };
        if self.started.elapsed() >= LIFETIME
            || self.listener.local_addr()? != SocketAddr::V4(self.local.listen())
            || self.socket.local_addr()? != SocketAddr::V4(us)
            || self.socket.peer_addr()? != SocketAddr::V4(them)
        {
            return Err(err("route session expired or endpoint changed"));
        }
        let mut fds = [PollFd::new(self.socket, PollFlags::RDHUP)];
        poll(
            &mut fds,
            Some(&Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )?;
        if !fds[0].revents().is_empty() {
            return Err(err("route socket closed"));
        }
        Ok(())
    }
}

/// A one-use handshake. Restart on any error, never retry a challenge.
pub struct DirectSession<'a> {
    link: Link<'a>,
    recovery_domain: Option<String>,
    ours: Hello,
    theirs: Option<Hello>,
    responded: bool,
}
impl<'a> DirectSession<'a> {
    /// `expected` is a local lookup constraint, not authority. Both identities
    /// must already be fenced to this installation and the exact same scope.
    pub fn start(
        owner: &OwnerCatalog,
        local: &'a IdentityLease,
        listener: &'a TcpListener,
        socket: &'a TcpStream,
        expected: SocketAddrV4,
    ) -> io::Result<Self> {
        let started = Instant::now();
        if expected.ip() != &Ipv4Addr::LOCALHOST
            || expected == local.listen()
            || local.namespace() != owner.namespace()
        {
            return Err(err("not a local peer"));
        }
        let (SocketAddr::V4(here), SocketAddr::V4(there)) =
            (socket.local_addr()?, socket.peer_addr()?)
        else {
            return Err(err("expected IPv4 route"));
        };
        let outbound = there == expected;
        let source = if outbound { here } else { there };
        if source.ip() != &Ipv4Addr::LOCALHOST
            || local.fence.scope.hull.contains(&source.port())
            || (!outbound && here != local.listen())
        {
            return Err(err("not a direct route endpoint"));
        }
        // Never wait for the catalog lock while holding an identity lease.
        let dir = LockedDir::exclusive(owner.anchor.open()?)?;
        let state = State::load(&dir, &owner.anchor)?;
        if state.namespace != owner.namespace() || !state.fences.contains(&local.fence) {
            return Err(err("local durable identity is not registered"));
        }
        let peer = state
            .fences
            .into_iter()
            .find(|f| f.listen == expected.port() && f.scope == local.fence.scope)
            .ok_or_else(|| err("no enrolled peer in scope"))?;
        let link = Link {
            local,
            listener,
            socket,
            peer,
            source,
            outbound,
            started,
        };
        link.check()?;
        Ok(Self {
            link,
            recovery_domain: None,
            ours: Hello {
                nonce: private::entropy()?,
            },
            theirs: None,
            responded: false,
        })
    }
    // Both peers derive this from their own verified durable record.
    pub(crate) fn for_recovery(mut self, roster: &str) -> Self {
        self.recovery_domain = Some(format!("nats-local-owner/recovery/v1/{roster}"));
        self
    }
    pub fn hello(&self) -> Hello {
        self.ours.clone()
    }
    // Both ends independently reconstruct this transcript from durable fences
    // and actual endpoints. No private filesystem data is sent to the peer.
    fn transcript(&self, ours: bool) -> io::Result<Vec<u8>> {
        let l = &self.link;
        let other = self
            .theirs
            .as_ref()
            .ok_or_else(|| err("peer challenge required"))?;
        let me = (&l.local.fence, &self.ours);
        let them = (&l.peer, other);
        let (dialer, acceptor) = if l.outbound { (me, them) } else { (them, me) };
        serde_json::to_vec(&(
            self.recovery_domain.as_deref().unwrap_or(DOMAIN),
            l.local.namespace(),
            l.source,
            dialer,
            acceptor,
            ours == l.outbound,
        ))
        .map_err(io::Error::other)
    }
    pub fn respond(&mut self, peer: Hello) -> io::Result<Proof> {
        self.responded = false;
        if self.theirs.is_some() {
            return Err(err("already responded"));
        }
        let reflected = peer.nonce == self.ours.nonce;
        self.theirs = Some(peer);
        self.link.check()?;
        if reflected {
            return Err(err("reflected route challenge"));
        }
        let local = self.link.local;
        let (_, doc) = {
            let _guard = local.genesis_guard()?;
            local.genesis_document()?
        };
        let key = KeyPair::from_seed(&doc.seed).map_err(|_| err("invalid local identity"))?;
        let signature = key
            .sign(&self.transcript(true)?)
            .map_err(|_| err("cannot sign direct proof"))?;
        let bytes: [u8; 64] = signature
            .try_into()
            .map_err(|_| err("unexpected signature length"))?;
        let mut first = [0; 32];
        let mut second = [0; 32];
        first.copy_from_slice(&bytes[..32]);
        second.copy_from_slice(&bytes[32..]);
        self.link.check()?;
        self.responded = true;
        Ok(Proof { first, second })
    }
    pub fn verify(self, proof: Proof) -> io::Result<DirectWitness<'a>> {
        if !self.responded {
            return Err(err("no successful direct response"));
        }
        let key = KeyPair::from_public_key(&self.link.peer.public_key)
            .map_err(|_| err("invalid peer identity"))?;
        key.verify(
            &self.transcript(false)?,
            &[proof.first, proof.second].concat(),
        )
        .map_err(|_| err("invalid direct proof"))?;
        self.link.check()?;
        Ok(DirectWitness(self.link))
    }
}

/// Session-local evidence only. Not a wire type, vote, membership or quorum.
pub struct DirectWitness<'a>(Link<'a>);
impl DirectWitness<'_> {
    pub(crate) fn checked_peer(&self, local: &IdentityLease) -> io::Result<&Fence> {
        if !self.0.outbound || !std::ptr::eq(local, self.0.local) {
            return Err(err("not this lease's outbound witness"));
        }
        self.0.check()?;
        Ok(&self.0.peer)
    }
    /// Inbound sessions have authenticated a signer but not dialled its listener.
    pub fn outbound_peer_key(&self, local: &IdentityLease) -> io::Result<&str> {
        Ok(&self.checked_peer(local)?.public_key)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::Scope;
    use serde::de::DeserializeOwned;
    use std::{
        fs::DirBuilder,
        io::{Read, Write},
        net::Shutdown,
        os::unix::fs::DirBuilderExt,
    };

    struct Lab {
        _work: tempfile::TempDir,
        owner: OwnerCatalog,
        leases: [IdentityLease; 3],
        listeners: [TcpListener; 3],
    }
    fn listeners() -> [TcpListener; 3] {
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
    }
    fn addresses(ls: &[TcpListener; 3]) -> [SocketAddrV4; 3] {
        ls.each_ref().map(|l| match l.local_addr().unwrap() {
            SocketAddr::V4(v) => v,
            _ => unreachable!(),
        })
    }
    impl Lab {
        fn new() -> Self {
            let work = tempfile::tempdir().unwrap();
            let dir = |name: &str| {
                let p = work.path().join(name);
                DirBuilder::new().mode(0o700).create(&p).unwrap();
                p
            };
            let owner = OwnerCatalog::provision(&dir("owner")).unwrap();
            let listeners = listeners();
            let addrs = addresses(&listeners);
            let scope = Scope::new("edge", addrs).unwrap();
            let leases = std::array::from_fn(|i| {
                let name = format!("node_{i}");
                owner.claim(&scope, &name, addrs[i], &dir(&name)).unwrap()
            });
            Self {
                _work: work,
                owner,
                leases,
                listeners,
            }
        }
        fn link(&self) -> (TcpStream, TcpStream) {
            let a = TcpStream::connect(self.leases[1].listen()).unwrap();
            let b = self.listeners[1].accept().unwrap().0;
            for s in [&a, &b] {
                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                s.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
            }
            (a, b)
        }
        fn start<'a>(&'a self, side: usize, s: &'a TcpStream) -> DirectSession<'a> {
            DirectSession::start(
                &self.owner,
                &self.leases[side],
                &self.listeners[side],
                s,
                self.leases[1 - side].listen(),
            )
            .unwrap()
        }
    }
    // Test transport only; production frame parsing stays with the route layer.
    fn across<T: Serialize + DeserializeOwned>(
        mut from: &TcpStream,
        mut to: &TcpStream,
        x: T,
    ) -> T {
        let bytes = serde_json::to_vec(&x).unwrap();
        assert!(bytes.len() < 512);
        from.write_all(&(bytes.len() as u16).to_be_bytes()).unwrap();
        from.write_all(&bytes).unwrap();
        let mut header = [0; 2];
        to.read_exact(&mut header).unwrap();
        let n = usize::from(u16::from_be_bytes(header));
        assert!(n < 512);
        let mut buf = vec![0; n];
        to.read_exact(&mut buf).unwrap();
        serde_json::from_slice(&buf).unwrap()
    }
    #[test]
    fn fresh_two_way_proof_over_real_route_only_outbound_can_witness() {
        let lab = Lab::new();
        let (a, b) = lab.link();
        let mut x = lab.start(0, &a);
        let mut y = lab.start(1, &b);
        let ah = across(&a, &b, x.hello());
        let bh = across(&b, &a, y.hello());
        let ap = across(&a, &b, x.respond(bh).unwrap());
        let bp = across(&b, &a, y.respond(ah).unwrap());
        let outgoing = x.verify(bp).unwrap();
        let incoming = y.verify(ap).unwrap();
        assert_eq!(
            outgoing.outbound_peer_key(&lab.leases[0]).unwrap(),
            lab.leases[1].public_key()
        );
        assert!(outgoing.checked_peer(&lab.leases[2]).is_err());
        assert!(incoming.checked_peer(&lab.leases[1]).is_err());
        b.shutdown(Shutdown::Write).unwrap();
        let mut byte = [0];
        assert_eq!((&a).read(&mut byte).unwrap(), 0);
        assert!(outgoing.checked_peer(&lab.leases[0]).is_err());
    }
    #[test]
    fn challenge_replay_on_same_socket_and_cross_session_exchange_fail() {
        let lab = Lab::new();
        let (a, b) = lab.link();
        let (other, _hold) = lab.link();
        let mut x = lab.start(0, &a);
        let mut y = lab.start(1, &b);
        let stale = y.respond(x.hello()).unwrap();
        let mut fresh = lab.start(0, &a);
        assert_ne!(x.ours.nonce, fresh.ours.nonce);
        fresh.respond(y.hello()).unwrap();
        assert!(fresh.verify(stale).is_err());
        let mut z = lab.start(0, &other);
        let mut t = lab.start(1, &b);
        let misrouted = t.respond(z.hello()).unwrap();
        z.respond(t.hello()).unwrap();
        assert!(z.verify(misrouted).is_err());
        let own = x.respond(y.hello()).unwrap();
        assert!(x.verify(own).is_err());
    }
    #[test]
    fn wrong_installation_different_hull_changed_listener_and_unknown_peer_fail() {
        let lab = Lab::new();
        let other = Lab::new();
        let (a, _b) = lab.link();
        let me = &lab.leases[0];
        let actual = lab.leases[1].listen();
        assert!(DirectSession::start(&other.owner, me, &lab.listeners[0], &a, actual).is_err());
        assert!(DirectSession::start(&lab.owner, me, &lab.listeners[2], &a, actual).is_err());
        assert!(DirectSession::start(
            &lab.owner,
            me,
            &lab.listeners[0],
            &a,
            lab.leases[2].listen()
        )
        .is_err());
        let remote = listeners();
        let addrs = addresses(&remote);
        let scope = Scope::new("edge", addrs).unwrap();
        let dir = lab._work.path().join("separate");
        DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let _separate = lab.owner.claim(&scope, "node_1", addrs[0], &dir).unwrap();
        for endpoint in &addrs[..2] {
            let direct = TcpStream::connect(endpoint).unwrap();
            assert!(
                DirectSession::start(&lab.owner, me, &lab.listeners[0], &direct, *endpoint)
                    .is_err()
            );
        }
    }
    #[test]
    fn expired_mutated_reflected_and_wrong_phase_fail() {
        let lab = Lab::new();
        let (a, b) = lab.link();
        let mut x = lab.start(0, &a);
        let mut y = lab.start(1, &b);
        assert!(x.respond(x.hello()).is_err());
        let mut p = y.respond(x.hello()).unwrap();
        p.first[1] ^= 1;
        let mut x2 = lab.start(0, &a);
        x2.ours = x.hello();
        x2.respond(y.hello()).unwrap();
        assert!(x2.verify(p).is_err());
        let mut y2 = lab.start(1, &b);
        let proof = y2.respond(x.hello()).unwrap();
        assert!(x.verify(proof).is_err());
        let mut consumed = lab.start(0, &a);
        let mut counterparty = lab.start(1, &b);
        let valid = counterparty.respond(consumed.hello()).unwrap();
        consumed.respond(counterparty.hello()).unwrap();
        assert!(consumed.respond(counterparty.hello()).is_err());
        assert!(consumed.verify(valid).is_err());
        let mut expired = lab.start(0, &a);
        expired.link.started -= LIFETIME;
        assert!(expired.respond(y.hello()).is_err());
    }
}
