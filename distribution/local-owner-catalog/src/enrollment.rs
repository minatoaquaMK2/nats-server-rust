// SPDX-License-Identifier: Apache-2.0
//! Bounded enrollment and recovery on a borrowed local route listener. Not Raft,
//! not a broker handshake or a readiness signal.
use crate::{
    attestation::{DirectSession, DirectWitness, Hello},
    err,
    genesis::{MembershipEvidence, Promise},
    IdentityLease, OwnerCatalog,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};
const MAGIC: [u8; 4] = *b"NRE1";
const CAP: usize = 1024;
struct Budget<'a> {
    deadline: Instant,
    stop: &'a AtomicBool,
    abort: AtomicBool,
}
impl Budget<'_> {
    fn left(&self) -> io::Result<Duration> {
        if self.stop.load(Ordering::Acquire) || self.abort.load(Ordering::Acquire) {
            return Err(ErrorKind::Interrupted.into());
        }
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(ErrorKind::TimedOut.into());
        }
        Ok(remaining)
    }
    fn retry<T>(&self, mut step: impl FnMut() -> io::Result<T>) -> io::Result<T> {
        loop {
            self.left()?;
            match step() {
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(self.left()?.min(Duration::from_millis(5)))
                }
                other => return other,
            }
        }
    }
    fn write(&self, mut socket: &TcpStream, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let n = self.retry(|| socket.write(bytes))?;
            if n == 0 {
                return Err(ErrorKind::WriteZero.into());
            }
            bytes = &bytes[n..];
        }
        Ok(())
    }
    fn read(&self, mut socket: &TcpStream, mut bytes: &mut [u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let n = self.retry(|| socket.read(bytes))?;
            if n == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            bytes = &mut bytes[n..];
        }
        Ok(())
    }
    fn send(&self, s: &TcpStream, v: &impl Serialize) -> io::Result<()> {
        let buf = serde_json::to_vec(v).map_err(io::Error::other)?;
        if buf.len() > CAP {
            return Err(err("oversize enrollment frame"));
        }
        self.write(s, &(buf.len() as u16).to_be_bytes())?;
        self.write(s, &buf)
    }
    fn recv<T: DeserializeOwned>(&self, s: &TcpStream) -> io::Result<T> {
        let mut header = [0; 2];
        self.read(s, &mut header)?;
        let n = u16::from_be_bytes(header) as usize;
        if !(1..=CAP).contains(&n) {
            return Err(err("invalid enrollment frame size"));
        }
        let mut buf = [0; CAP];
        self.read(s, &mut buf[..n])?;
        serde_json::from_slice(&buf[..n]).map_err(|_| err("invalid enrollment frame"))
    }
    fn connect(&self, addr: SocketAddrV4) -> io::Result<TcpStream> {
        self.retry(|| {
            match TcpStream::connect_timeout(
                &addr.into(),
                self.left()?.min(Duration::from_millis(50)),
            ) {
                Err(e)
                    if matches!(e.kind(), ErrorKind::ConnectionRefused | ErrorKind::TimedOut) =>
                {
                    Err(ErrorKind::WouldBlock.into())
                }
                other => other,
            }
        })
    }
}
fn handshake<'a>(
    budget: &Budget<'_>,
    owner: &OwnerCatalog,
    lease: &'a IdentityLease,
    listener: &'a TcpListener,
    s: &'a TcpStream,
    peer: SocketAddrV4,
) -> io::Result<DirectWitness<'a>> {
    let session = budget.retry(|| DirectSession::start(owner, lease, listener, s, peer))?;
    exchange(budget, s, session)
}
fn exchange<'a>(
    budget: &Budget<'_>,
    s: &'a TcpStream,
    mut session: DirectSession<'a>,
) -> io::Result<DirectWitness<'a>> {
    budget.send(s, &session.hello())?;
    let hello: Hello = budget.recv(s)?;
    budget.send(s, &session.respond(hello)?)?;
    session.verify(budget.recv(s)?)
}
fn setup(s: &TcpStream) -> io::Result<()> {
    s.set_nonblocking(true)?;
    s.set_nodelay(true)
}
fn incoming(
    b: &Budget<'_>,
    owner: &OwnerCatalog,
    lease: &IdentityLease,
    listener: &TcpListener,
    peers: [SocketAddrV4; 2],
) -> io::Result<[(SocketAddrV4, TcpStream); 2]> {
    let accept = |prior: Option<SocketAddrV4>| -> io::Result<(SocketAddrV4, TcpStream)> {
        let (s, source) = b.retry(|| listener.accept())?;
        if !source.ip().is_loopback() {
            return Err(err("nonlocal enrollment"));
        }
        setup(&s)?;
        let mut tag = [0; 4];
        b.read(&s, &mut tag)?;
        if tag != MAGIC {
            return Err(err("unknown enrollment version"));
        }
        let mut hint = [0; 2];
        b.read(&s, &mut hint)?;
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, u16::from_be_bytes(hint));
        if !peers.contains(&addr) || Some(addr) == prior {
            return Err(err("duplicate or foreign enrollment hint"));
        }
        // Only sent after the acceptor holds its original lease. The hint is
        // untrusted until verification against the independent owner record.
        b.write(&s, &MAGIC)?;
        handshake(b, owner, lease, listener, &s, addr)?;
        Ok((addr, s))
    };
    let first = accept(None)?;
    let second = accept(Some(first.0))?;
    Ok([first, second])
}
/// A blocking, cancellable *first enrollment* attempt. Call off the async
/// executor. The caller keeps the same listener, now nonblocking. Incomplete
/// attempts may leave an immutable local promise; never discard it to retry.
/// A returned receipt does not imply quorum or successful peer activation.
pub fn enroll(
    owner: &OwnerCatalog,
    lease: &IdentityLease,
    listener: &TcpListener,
    stop: &AtomicBool,
    timeout: Duration,
) -> io::Result<MembershipEvidence> {
    let b = budget_for_listener(lease, listener, stop, timeout)?;
    if b.retry(|| owner.certified_members(lease))?.is_some() {
        return Err(err("already certified; not fresh enrollment"));
    }
    let peers: Vec<_> = lease
        .fence
        .scope
        .hull
        .iter()
        .copied()
        .filter(|p| *p != lease.listen().port())
        .map(|p| SocketAddrV4::new(Ipv4Addr::LOCALHOST, p))
        .collect();
    let peers: [SocketAddrV4; 2] = peers.try_into().map_err(|_| err("invalid scope"))?;
    listener.set_nonblocking(true)?;
    let dial = |addr| -> io::Result<TcpStream> {
        let s = b.connect(addr)?;
        setup(&s)?;
        b.write(&s, &MAGIC)?;
        b.write(&s, &lease.listen().port().to_be_bytes())?;
        let mut tag = [0; 4];
        b.read(&s, &mut tag)?;
        if tag != MAGIC {
            return Err(err("unknown enrollment version"));
        }
        Ok(s)
    };
    thread::scope(|scope| {
        let worker = thread::Builder::new().spawn_scoped(scope, || {
            let result = incoming(&b, owner, lease, listener, peers);
            if result.is_err() {
                b.abort.store(true, Ordering::Release)
            }
            result
        })?;
        let result = (|| {
            let a = dial(peers[0])?;
            let wa = handshake(&b, owner, lease, listener, &a, peers[0])?;
            let c = dial(peers[1])?;
            let wc = handshake(&b, owner, lease, listener, &c, peers[1])?;
            let issuers = [
                wa.outbound_peer_key(lease)?.to_owned(),
                wc.outbound_peer_key(lease)?.to_owned(),
            ];
            let [(px, x), (py, y)] = worker
                .join()
                .map_err(|_| err("enrollment receiver stopped"))??;
            b.left()?;
            let ours = lease.promise_genesis([wa, wc])?;
            b.send(&a, &ours)?;
            b.send(&c, &ours)?;
            let left: Promise = b.recv(&x)?;
            let right: Promise = b.recv(&y)?;
            for (addr, statement) in [(px, &left), (py, &right)] {
                let i = peers
                    .iter()
                    .position(|p| *p == addr)
                    .ok_or_else(|| err("unknown signer endpoint"))?;
                if statement.issuer() != issuers[i] {
                    return Err(err("enrollment signer does not match direct peer"));
                }
            }
            b.left()?;
            lease.certify_genesis([ours, left, right])?;
            let result = b
                .retry(|| owner.certified_members(lease))?
                .ok_or_else(|| err("missing certificate"))?;
            b.left()?;
            Ok(result)
        })();
        b.abort.store(true, Ordering::Release);
        result
    })
}

const RECOVERY: [u8; 4] = *b"NRR1";

fn budget_for_listener<'a>(
    lease: &IdentityLease,
    listener: &TcpListener,
    stop: &'a AtomicBool,
    timeout: Duration,
) -> io::Result<Budget<'a>> {
    let budget = Budget {
        deadline: Instant::now() + timeout.min(Duration::from_secs(8)),
        stop,
        abort: AtomicBool::new(false),
    };
    budget.left()?;
    if listener.local_addr()? != lease.listen().into() {
        return Err(err("route listener and lease differ"));
    }
    Ok(budget)
}

/// Serve one authenticated original member from the immutable historic certificate.
/// The caller retains the listener, now nonblocking. No new promise is signed.
pub fn serve_recovery(
    owner: &OwnerCatalog,
    lease: &IdentityLease,
    listener: &TcpListener,
    stop: &AtomicBool,
    timeout: Duration,
) -> io::Result<()> {
    let b = budget_for_listener(lease, listener, stop, timeout)?;
    listener.set_nonblocking(true)?;
    let (s, source) = b.retry(|| listener.accept())?;
    if !source.ip().is_loopback() {
        return Err(err("nonlocal recovery"));
    }
    setup(&s)?;
    let mut tag = [0; 4];
    b.read(&s, &mut tag)?;
    if tag != RECOVERY {
        return Err(err("unknown recovery version"));
    }
    let mut hint = [0; 2];
    b.read(&s, &mut hint)?;
    let peer = SocketAddrV4::new(Ipv4Addr::LOCALHOST, u16::from_be_bytes(hint));
    let roster = b
        .retry(|| owner.certified_members(lease))?
        .ok_or_else(|| err("no founding certificate"))?
        .certificate()
        .roster_id()
        .to_owned();
    let session = b.retry(|| DirectSession::start(owner, lease, listener, &s, peer))?;
    exchange(&b, &s, session.for_recovery(&roster))?;
    let requested: String = b.recv(&s)?;
    let evidence = b
        .retry(|| owner.certified_members(lease))?
        .ok_or_else(|| err("no founding certificate"))?;
    if requested != roster || requested != evidence.certificate().roster_id() {
        return Err(err("foreign recovery roster"));
    }
    for proof in evidence.certificate().promises() {
        b.send(&s, proof)?;
    }
    Ok(())
}

/// Recover an existing durable promise from one directly authenticated peer.
/// The other original signer may be offline. This proves no live quorum.
pub fn recover(
    owner: &OwnerCatalog,
    lease: &IdentityLease,
    listener: &TcpListener,
    peer: SocketAddrV4,
    stop: &AtomicBool,
    timeout: Duration,
) -> io::Result<MembershipEvidence> {
    let b = budget_for_listener(lease, listener, stop, timeout)?;
    if peer.ip() != &Ipv4Addr::LOCALHOST
        || peer == lease.listen()
        || !lease.fence.scope.hull.contains(&peer.port())
    {
        return Err(err("foreign recovery endpoint"));
    }
    let roster = b.retry(|| owner.promised_roster(lease))?;
    let s = b.connect(peer)?;
    setup(&s)?;
    b.write(&s, &RECOVERY)?;
    b.write(&s, &lease.listen().port().to_be_bytes())?;
    let session = b.retry(|| DirectSession::start(owner, lease, listener, &s, peer))?;
    let witness = exchange(&b, &s, session.for_recovery(&roster))?;
    witness.outbound_peer_key(lease)?;
    b.send(&s, &roster)?;
    let proofs: [Promise; 3] = [b.recv(&s)?, b.recv(&s)?, b.recv(&s)?];
    if proofs.iter().any(|p| p.roster_id() != roster) {
        return Err(err("foreign recovery roster"));
    }
    b.retry(|| owner.install_recovery(lease, proofs.clone()))?;
    b.retry(|| owner.certified_members(lease))?
        .ok_or_else(|| err("missing recovered certificate"))
}

#[cfg(test)]
mod budget_tests {
    use super::*;

    #[test]
    fn check_deadline_and_cancellation_before_retrying_io() {
        let stop = AtomicBool::new(false);
        let mut budget = Budget {
            deadline: Instant::now(),
            stop: &stop,
            abort: AtomicBool::new(false),
        };
        let no_io = || -> io::Result<()> { panic!("attempted I/O after cancellation") };
        assert_eq!(budget.retry(no_io).unwrap_err().kind(), ErrorKind::TimedOut);
        budget.deadline = Instant::now() + Duration::from_secs(5);
        budget.abort.store(true, Ordering::Release);
        assert_eq!(
            budget.retry(no_io).unwrap_err().kind(),
            ErrorKind::Interrupted
        );
        budget.abort.store(false, Ordering::Release);
        let mut calls = 0;
        let result: io::Result<()> = budget.retry(|| {
            calls += 1;
            stop.store(true, Ordering::Release);
            Err(ErrorKind::WouldBlock.into())
        });
        assert_eq!(result.unwrap_err().kind(), ErrorKind::Interrupted);
        assert_eq!(calls, 1);
        assert_eq!(
            budget.retry(no_io).unwrap_err().kind(),
            ErrorKind::Interrupted
        );
    }
}
