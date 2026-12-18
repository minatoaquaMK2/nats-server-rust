// SPDX-License-Identifier: Apache-2.0
//! Socket-level regressions for the Rust-only, pinned loopback route extension.
use nats_rust_routes::{
    ControlChannel, ControlMember, ControlPacket, ControlPins, Publication, Routes, ServerConfig,
};
use nkeys::KeyPair;
use std::{net::TcpListener, sync::Arc, time::Duration};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};

struct Mesh {
    keys: [Arc<KeyPair>; 3],
    configs: [ServerConfig; 3],
}
impl Mesh {
    fn new() -> Self {
        Self::reserved().0
    }
    fn reserved() -> (Self, [TcpListener; 3]) {
        let keys: [_; 3] = std::array::from_fn(|_| Arc::new(KeyPair::new_server()));
        let sockets: [_; 3] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
        let configs = std::array::from_fn(|i| ServerConfig {
            server_name: ["A", "B", "C"][i].into(),
            server_id: keys[i].public_key(),
            cluster_name: "ControlTest".into(),
            listen: sockets[i].local_addr().unwrap(),
            // A has no seeds; no server can infer fixed membership from its
            // own seed list. C also has a direct link to B.
            seeds: sockets[..i]
                .iter()
                .map(|s| s.local_addr().unwrap())
                .collect(),
            max_payload: 1024,
        });
        (Self { keys, configs }, sockets)
    }
    fn pins(&self, i: usize) -> ControlPins {
        ControlPins {
            own: self.keys[i].clone(),
            group: "Local/Orders".into(),
            members: std::array::from_fn(|n| {
                let cfg = &self.configs[(n + i) % 3];
                ControlMember {
                    server_id: cfg.server_id.clone(),
                    name: cfg.server_name.clone(),
                    listen: cfg.listen,
                }
            }),
        }
    }
    async fn start(&self, i: usize) -> (ControlChannel, mpsc::UnboundedReceiver<Publication>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let ch = Routes::start_controlled(self.configs[i].clone(), tx, self.pins(i), None)
            .await
            .unwrap();
        (ch, rx)
    }
    fn id(&self, i: usize) -> &str {
        &self.configs[i].server_id
    }
}
async fn wait(cond: impl Fn() -> bool) {
    timeout(Duration::from_secs(6), async {
        while !cond() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("control routes did not converge");
}
async fn recv(c: &mut ControlChannel) -> ControlPacket {
    timeout(Duration::from_secs(2), c.inbox.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn three_real_routes_separate_control_from_core_and_expire_old_connections() {
    let mesh = Mesh::new();
    let (mut a, mut core_a) = mesh.start(0).await;
    let (mut b, mut core_b) = mesh.start(1).await;
    let (mut c, mut core_c) = mesh.start(2).await;
    wait(|| [&a, &b, &c].iter().all(|p| p.routes.count() == 2)).await;
    b.routes.subscribe("$SYS", ">", None);
    b.routes.subscribe("$G", "orders.*", None);
    wait(|| {
        a.routes.has_interest("$G", "orders.one")
            && a.routes.has_interest("$SYS", "$JS.RUST.CTRL.V1")
    })
    .await;
    let ab = a.routes.control_peer(mesh.id(1)).unwrap();
    assert!(a.routes.control_peer(mesh.id(0)).is_none());
    assert!(a.routes.send_control(&ab, b"").is_err());
    assert!(a
        .routes
        .send_control(&ab, &vec![1; 3 * 1024 * 1024 + 1])
        .is_err());
    assert!(!a.routes.publish(Publication {
        account: "$SYS".into(),
        subject: "$JS.RUST.CTRL.V1".into(),
        payload: "ordinary".into(),
        ..Publication::default()
    }));
    // The control transport has its own bounded budget; the normal client
    // limit stays 1024 on this very same socket.
    let data = vec![0xa5; 8192];
    a.routes.send_control(&ab, &data).unwrap();
    let first = recv(&mut b).await;
    assert_eq!(first.from.server_id(), mesh.id(0));
    assert_eq!(first.payload.as_ref(), data.as_slice());
    b.routes.send_control(&first.from, b"reply").unwrap();
    let reply = recv(&mut a).await;
    assert_eq!(reply.payload.as_ref(), b"reply");
    assert_eq!(reply.from, ab);
    let mut ordinary = Publication {
        subject: "orders.one".into(),
        payload: data.into(),
        ..Publication::default()
    };
    assert!(!a.routes.publish(ordinary.clone()));
    ordinary.payload = "core".into();
    assert!(a.routes.publish(ordinary.clone()));
    assert_eq!(
        timeout(Duration::from_secs(2), core_b.recv())
            .await
            .unwrap(),
        Some(ordinary)
    );
    assert!(core_a.try_recv().is_err() && core_b.try_recv().is_err() && core_c.try_recv().is_err());
    assert!(
        a.inbox.try_recv().is_err() && b.inbox.try_recv().is_err() && c.inbox.try_recv().is_err()
    );
    let stale = b.routes.control_peer(mesh.id(0)).unwrap();
    a.routes.shutdown();
    wait(|| b.routes.count() == 1 && c.routes.count() == 1).await;
    assert!(b
        .routes
        .send_control(&stale, b"must not be delivered")
        .is_err());
    let bc = b.routes.control_peer(mesh.id(2)).unwrap();
    b.routes.send_control(&bc, b"survivor").unwrap();
    assert_eq!(recv(&mut c).await.payload.as_ref(), b"survivor");
    let (mut new_a, _rx) = mesh.start(0).await;
    wait(|| new_a.routes.count() == 2 && b.routes.count() == 2 && c.routes.count() == 2).await;
    assert!(b.routes.send_control(&stale, b"stale").is_err());
    let current = b.routes.control_peer(mesh.id(0)).unwrap();
    assert_ne!(stale, current);
    b.routes.send_control(&current, b"new").unwrap();
    assert_eq!(recv(&mut new_a).await.payload.as_ref(), b"new");
    assert!(new_a.inbox.try_recv().is_err());
}

#[tokio::test]
async fn fixed_membership_is_not_discovery_or_possession_of_a_name() {
    let mesh = Mesh::new();
    let mut cfg = mesh.configs[0].clone();
    cfg.seeds.push("127.0.0.1:1".parse().unwrap());
    assert!(
        Routes::start_controlled(cfg, mpsc::unbounded_channel().0, mesh.pins(0), None)
            .await
            .is_err()
    );
    let mut pins = mesh.pins(0);
    pins.own = mesh.keys[1].clone();
    assert!(Routes::start_controlled(
        mesh.configs[0].clone(),
        mpsc::unbounded_channel().0,
        pins,
        None
    )
    .await
    .is_err());
    let mut pins = mesh.pins(0);
    pins.members[2].name = pins.members[1].name.clone();
    assert!(Routes::start_controlled(
        mesh.configs[0].clone(),
        mpsc::unbounded_channel().0,
        pins,
        None
    )
    .await
    .is_err());
    let (a, _rx) = mesh.start(0).await;
    // Same server IDs, names and endpoints but a different intended group:
    // neither side may register or replay subscriptions to the other.
    let mut pins = mesh.pins(1);
    pins.group = "Local/Other".into();
    let b = Routes::start_controlled(
        mesh.configs[1].clone(),
        mpsc::unbounded_channel().0,
        pins,
        None,
    )
    .await
    .unwrap();
    b.routes.subscribe("$G", "only.here", None);
    sleep(Duration::from_millis(550)).await;
    assert_eq!((a.routes.count(), b.routes.count()), (0, 0));
    assert!(!a.routes.has_interest("$G", "only.here"));
    assert!(a.routes.control_peer(mesh.id(1)).is_none());
}

#[tokio::test]
async fn prebound_keeps_original_accept_queue_and_cancels_pending_handshake() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    let (mesh, [socket, _b, _c]) = Mesh::reserved();
    let addr = socket.local_addr().unwrap();
    let mut queued = BufReader::new(tokio::net::TcpStream::connect(addr).await.unwrap());
    let (tx, _rx) = mpsc::unbounded_channel();
    let ch =
        Routes::start_controlled_prebound(mesh.configs[0].clone(), tx, mesh.pins(0), None, socket)
            .await
            .unwrap();
    assert_eq!(ch.routes.listener_addr(), Some(addr));
    let mut greeting = String::new();
    timeout(Duration::from_secs(2), queued.read_line(&mut greeting))
        .await
        .unwrap()
        .unwrap();
    let info: serde_json::Value =
        serde_json::from_str(greeting.strip_prefix("INFO ").unwrap()).unwrap();
    assert_eq!(info["server_id"], mesh.id(0));
    assert_eq!(ch.routes.count(), 0);
    assert!(TcpListener::bind(addr).is_err());
    ch.routes.shutdown();
    let mut byte = [0];
    assert_eq!(
        timeout(Duration::from_secs(2), queued.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    // Successful bind is covered separately on a socket with no TIME_WAIT.
}

#[tokio::test]
async fn prebound_rejects_wrong_listener_and_wrong_identity_and_releases_on_drop() {
    let (mesh, [a, b, c]) = Mesh::reserved();
    let wrong_addr = b.local_addr().unwrap();
    let err = Routes::start_controlled_prebound(
        mesh.configs[0].clone(),
        mpsc::unbounded_channel().0,
        mesh.pins(0),
        None,
        b,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    let _released = TcpListener::bind(wrong_addr).unwrap();
    let mut bad = mesh.pins(2);
    bad.own = mesh.keys[0].clone();
    assert!(Routes::start_controlled_prebound(
        mesh.configs[2].clone(),
        mpsc::unbounded_channel().0,
        bad,
        None,
        c
    )
    .await
    .is_err());
    let _invalid_released = TcpListener::bind(mesh.configs[2].listen).unwrap();
    let addr = a.local_addr().unwrap();
    let ch = Routes::start_controlled_prebound(
        mesh.configs[0].clone(),
        mpsc::unbounded_channel().0,
        mesh.pins(0),
        None,
        a,
    )
    .await
    .unwrap();
    assert!(TcpListener::bind(addr).is_err());
    drop(ch);
    wait(|| TcpListener::bind(addr).is_ok()).await;
}

#[tokio::test]
async fn prebound_and_fresh_routes_share_the_same_pinned_protocol() {
    let (mesh, [a, b, _c]) = Mesh::reserved();
    let (tx, mut core) = mpsc::unbounded_channel();
    let mut ch =
        Routes::start_controlled_prebound(mesh.configs[0].clone(), tx, mesh.pins(0), None, a)
            .await
            .unwrap();
    drop(b); // Only the conventional peer uses its original bind path.
    let (peer, _rx) = mesh.start(1).await;
    wait(|| ch.routes.count() == 1 && peer.routes.count() == 1).await;
    let target = peer.routes.control_peer(mesh.id(0)).unwrap();
    peer.routes.send_control(&target, b"handoff").unwrap();
    let message = recv(&mut ch).await;
    assert_eq!(message.from.server_id(), mesh.id(1));
    assert_eq!(message.payload.as_ref(), b"handoff");
    assert!(core.try_recv().is_err());
    ch.routes.shutdown();
    wait(|| peer.routes.count() == 0).await;
    assert!(peer.routes.send_control(&target, b"expired").is_err());
    peer.routes.shutdown();
}
