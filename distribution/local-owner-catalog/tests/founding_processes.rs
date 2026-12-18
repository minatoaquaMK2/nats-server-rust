// SPDX-License-Identifier: Apache-2.0
//! Synthetic loopback protocol harness only; not the server CLI or a Raft node.
#![cfg(target_os = "linux")]
use nats_local_owner_catalog::{
    attestation::{DirectSession, Hello, Proof},
    genesis::Promise,
    OwnerCatalog, Scope,
};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    env, fs,
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};
const ROOT: &str = "NROC_THREE_SYNTHETIC_PROCESSES";
const SLOT: &str = "NROC_THREE_SLOT";
const DEADLINE: Duration = Duration::from_secs(12);
fn until<T>(mut operation: impl FnMut() -> io::Result<T>) -> T {
    let t = Instant::now();
    loop {
        match operation() {
            Ok(value) => return value,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::NotFound
                ) && t.elapsed() < DEADLINE =>
            {
                thread::sleep(Duration::from_millis(5))
            }
            Err(e) => panic!("fixture deadline or failure: {e}"),
        }
    }
}
fn addresses(root: &Path) -> [SocketAddrV4; 3] {
    [0, 1, 2].map(|i| {
        until(|| fs::read_to_string(root.join(format!("addr-{i}"))))
            .parse()
            .unwrap()
    })
}
fn send(mut s: &TcpStream, data: &impl Serialize) {
    let bytes = serde_json::to_vec(data).unwrap();
    assert!(bytes.len() < 1024);
    s.write_all(&(bytes.len() as u16).to_be_bytes()).unwrap();
    s.write_all(&bytes).unwrap();
}
fn recv<T: DeserializeOwned>(mut s: &TcpStream) -> T {
    let mut header = [0; 2];
    s.read_exact(&mut header).unwrap();
    let size = usize::from(u16::from_be_bytes(header));
    assert!(size < 1024);
    let mut buf = vec![0; size];
    s.read_exact(&mut buf).unwrap();
    serde_json::from_slice(&buf).unwrap()
}
fn socket(s: TcpStream) -> TcpStream {
    s.set_nodelay(true).unwrap();
    s.set_read_timeout(Some(DEADLINE)).unwrap();
    s.set_write_timeout(Some(DEADLINE)).unwrap();
    s
}
fn member(root: &Path, i: usize) {
    assert!(i < 3);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let tmp = root.join(format!("binding-{i}"));
    fs::write(&tmp, listener.local_addr().unwrap().to_string()).unwrap();
    fs::rename(&tmp, root.join(format!("addr-{i}"))).unwrap();
    let addr = addresses(root);
    let scope = Scope::new("triple", addr).unwrap();
    // Startup and handshake retry only a contended nonblocking file lock;
    // missing owner state is not a recoverable startup outcome.
    let lock = |e: io::Error| {
        if e.kind() == io::ErrorKind::NotFound {
            io::Error::other(e)
        } else {
            e
        }
    };
    let owner = until(|| OwnerCatalog::open(&root.join("catalog")).map_err(lock));
    let name = format!("member_{i}");
    let lease = until(|| {
        owner
            .claim(&scope, &name, addr[i], &root.join(&name))
            .map_err(lock)
    });
    fs::write(root.join(format!("ready-{i}")), []).unwrap();
    for k in 0..3 {
        until(|| fs::metadata(root.join(format!("ready-{k}"))));
    }
    let peers = [(i + 1) % 3, (i + 2) % 3];
    let mut tx: [Option<TcpStream>; 3] = [None, None, None];
    let mut rx: [Option<TcpStream>; 3] = [None, None, None];
    for j in peers {
        let s = socket(TcpStream::connect_timeout(&addr[j].into(), DEADLINE).unwrap());
        send(&s, &i);
        tx[j] = Some(s);
    }
    for _ in peers {
        let s = socket(listener.accept().unwrap().0);
        let j: usize = recv(&s);
        assert!(peers.contains(&j));
        assert!(rx[j].replace(s).is_none());
    }
    let mut outbound = Vec::new();
    for (from, to) in [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)] {
        let (s, j) = if i == from {
            (tx[to].as_ref().unwrap(), to)
        } else if i == to {
            (rx[from].as_ref().unwrap(), from)
        } else {
            continue;
        };
        let mut session =
            until(|| DirectSession::start(&owner, &lease, &listener, s, addr[j]).map_err(lock));
        send(s, &session.hello());
        let challenge: Hello = recv(s);
        send(s, &session.respond(challenge).unwrap());
        let proof: Proof = recv(s);
        let witness = session.verify(proof).unwrap();
        if i == from {
            outbound.push(witness);
        } else {
            assert!(witness.outbound_peer_key(&lease).is_err());
        }
    }
    let mine = lease
        .promise_genesis(outbound.try_into().ok().unwrap())
        .unwrap();
    for j in peers {
        send(tx[j].as_ref().unwrap(), &mine);
    }
    let [a, b] = peers.map(|j| recv::<Promise>(rx[j].as_ref().unwrap()));
    let cert = lease.certify_genesis([a, mine, b]).unwrap();
    assert_eq!(lease.genesis_certificate().unwrap(), Some(cert));
}
struct Group(Vec<Child>);
impl Drop for Group {
    fn drop(&mut self) {
        for child in &mut self.0 {
            if !matches!(child.try_wait(), Ok(Some(_))) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}
#[test]
fn three_process_direct_founding_and_cold_read() {
    if let Some(dir) = env::var_os(ROOT) {
        let root = PathBuf::from(dir);
        member(&root, env::var(SLOT).unwrap().parse().unwrap());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for sub in ["catalog", "member_0", "member_1", "member_2"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join(sub))
            .unwrap();
    }
    OwnerCatalog::provision(&root.join("catalog")).unwrap();
    let mut children = Group(Vec::new());
    for i in 0..3 {
        children.0.push(
            Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "three_process_direct_founding_and_cold_read",
                    "--nocapture",
                ])
                .env(ROOT, root)
                .env(SLOT, i.to_string())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
    }
    let t = Instant::now();
    loop {
        let mut running = false;
        for child in &mut children.0 {
            match child.try_wait().unwrap() {
                Some(status) => assert!(status.success(), "participant {status}"),
                None => running = true,
            }
        }
        if !running {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "participants stalled"
        );
        thread::sleep(Duration::from_millis(10));
    }
    // All founding processes gone: reopen all private stores from disk only.
    let owner = OwnerCatalog::open(&root.join("catalog")).unwrap();
    let addr = addresses(root);
    let scope = Scope::new("triple", addr).unwrap();
    let receipts = [0, 1, 2].map(|i| {
        let name = format!("member_{i}");
        let lease = owner
            .claim(&scope, &name, addr[i], &root.join(&name))
            .unwrap();
        let cert = lease.genesis_certificate().unwrap().unwrap();
        assert!(cert
            .promises()
            .iter()
            .any(|p| p.issuer() == lease.public_key()));
        cert
    });
    assert_eq!(receipts[0], receipts[1]);
    assert_eq!(receipts[1], receipts[2]);
}
