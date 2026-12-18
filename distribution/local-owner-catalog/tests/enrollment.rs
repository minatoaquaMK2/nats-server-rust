// SPDX-License-Identifier: Apache-2.0
#![cfg(target_os = "linux")]
use nats_local_owner_catalog::{enrollment::enroll, OwnerCatalog, Scope};
use std::{
    env, fs, io,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::unix::fs::DirBuilderExt,
    path::Path,
    process::{Child, Command, Stdio},
    sync::atomic::AtomicBool,
    thread,
    time::{Duration, Instant},
};
const STATE: &str = "NROC_ENROLL_TEST_STATE";
const CONFIG: &str = "NROC_ENROLL_TEST_ENDPOINTS";
fn mkdir(p: &Path) {
    fs::DirBuilder::new().mode(0o700).create(p).unwrap()
}
fn sockets() -> [TcpListener; 3] {
    [0; 3].map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
}
fn addresses(ls: &[TcpListener; 3]) -> [SocketAddrV4; 3] {
    ls.each_ref()
        .map(|s| SocketAddrV4::new(Ipv4Addr::LOCALHOST, s.local_addr().unwrap().port()))
}
fn label(a: SocketAddrV4) -> String {
    format!("N{}", a.port())
}
fn retry<T>(mut f: impl FnMut() -> io::Result<T>) -> T {
    let t = Instant::now();
    loop {
        match f() {
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    && t.elapsed() < Duration::from_secs(2) =>
            {
                thread::sleep(Duration::from_millis(5))
            }
            other => return other.unwrap(),
        }
    }
}
fn child(root: &Path, addr: [SocketAddrV4; 3]) {
    let local = addr[0];
    let listener = TcpListener::bind(local).unwrap();
    let owner = retry(|| OwnerCatalog::open(&root.join("catalog")));
    let scope = Scope::new("triple", addr).unwrap();
    let name = label(local);
    let lease = retry(|| owner.claim(&scope, &name, local, &root.join(&name)));
    let receipt = enroll(
        &owner,
        &lease,
        &listener,
        &AtomicBool::new(false),
        Duration::from_secs(7),
    )
    .unwrap();
    assert_eq!(
        receipt.certificate(),
        &lease.genesis_certificate().unwrap().unwrap()
    );
    assert_eq!(
        listener.local_addr().unwrap(),
        std::net::SocketAddr::V4(local)
    );
    assert!(TcpListener::bind(local).is_err());
}
struct Children(Vec<Child>);
impl Drop for Children {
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
fn no_fixture_barrier() {
    if let Some(root) = env::var_os(STATE) {
        child(
            Path::new(&root),
            serde_json::from_str(&env::var(CONFIG).unwrap()).unwrap(),
        );
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let addr = addresses(&sockets());
    mkdir(&root.join("catalog"));
    let owner = OwnerCatalog::provision(&root.join("catalog")).unwrap();
    for a in addr {
        mkdir(&root.join(label(a)));
    }
    let mut group = Children(Vec::new());
    let mut ordered = addr;
    for _ in 0..3 {
        ordered.rotate_right(1);
        group.0.push(
            Command::new(env::current_exe().unwrap())
                .args(["--exact", "no_fixture_barrier", "--nocapture"])
                .env(STATE, root)
                .env(CONFIG, serde_json::to_string(&ordered).unwrap())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        thread::sleep(Duration::from_millis(90));
    }
    let t = Instant::now();
    loop {
        let mut live = false;
        for c in &mut group.0 {
            if let Some(exit) = c.try_wait().unwrap() {
                assert!(exit.success(), "child: {exit}");
            } else {
                live = true
            }
        }
        if !live {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(12));
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 4);
    let scope = Scope::new("triple", addr).unwrap();
    let data = addr.map(|a| {
        let name = label(a);
        let lease = owner.claim(&scope, &name, a, &root.join(&name)).unwrap();
        owner.certified_members(&lease).unwrap().unwrap()
    });
    assert_eq!(data[0], data[1]);
    assert_eq!(data[1], data[2]);
}

#[test]
fn two_nodes_and_silent_endpoint_never_certify() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let sockets = sockets();
    let addr = addresses(&sockets);
    mkdir(&root.join("catalog"));
    let owner = OwnerCatalog::provision(&root.join("catalog")).unwrap();
    let scope = Scope::new("triple", addr).unwrap();
    let leases = [0, 1].map(|i| {
        let name = label(addr[i]);
        let path = root.join(&name);
        mkdir(&path);
        owner.claim(&scope, &name, addr[i], &path).unwrap()
    });
    let run = |i: usize| {
        enroll(
            &owner,
            &leases[i],
            &sockets[i],
            &AtomicBool::new(false),
            Duration::from_millis(500),
        )
    };
    let started = Instant::now();
    thread::scope(|s| {
        let a = s.spawn(|| run(0));
        assert!(run(1).is_err());
        assert!(a.join().unwrap().is_err());
    });
    assert!(started.elapsed() < Duration::from_secs(3));
    for lease in &leases {
        assert!(lease.genesis_certificate().unwrap().is_none());
    }
}
#[test]
fn cancel_during_silent_peer_preserves_listener() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let ls = sockets();
    let addr = addresses(&ls);
    let scope = Scope::new("triple", addr).unwrap();
    mkdir(&root.join("catalog"));
    let owner = OwnerCatalog::provision(&root.join("catalog")).unwrap();
    mkdir(&root.join("N"));
    let lease = owner.claim(&scope, "N", addr[0], &root.join("N")).unwrap();
    let stop = AtomicBool::new(false);
    let t = Instant::now();
    thread::scope(|s| {
        let job = s.spawn(|| enroll(&owner, &lease, &ls[0], &stop, Duration::from_secs(7)));
        thread::sleep(Duration::from_millis(80));
        stop.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(
            job.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
    });
    assert!(t.elapsed() < Duration::from_secs(3));
    assert!(lease.genesis_certificate().unwrap().is_none());
    assert!(TcpListener::bind(addr[0]).is_err());
}
