// SPDX-License-Identifier: Apache-2.0
#![cfg(feature = "replica-ingress")]
use nats_rust_jetstream::replica::IngressReply;
use nats_rust_routes::{ControlMember, ControlPins};
use nats_server_rust::{RoutedListeners, RoutedReplicaOptions, Server};
use nkeys::KeyPair;
use std::{
    net::{SocketAddr, TcpListener},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

struct Fixture {
    _root: tempfile::TempDir,
    options: RoutedReplicaOptions,
    pins: ControlPins,
    pair: RoutedListeners,
    _peers: [TcpListener; 2],
}
fn fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let bind = || TcpListener::bind("127.0.0.1:0").unwrap();
    let pair = RoutedListeners {
        client: bind(),
        route: bind(),
    };
    let peers = [bind(), bind()];
    let ports = [&pair.route, &peers[0], &peers[1]].map(|s| s.local_addr().unwrap());
    let cfg = format!(
        r#"listen: "{}"
server_name: A
authorization {{ token: "synthetic-local-token-not-a-secret" }}
jetstream {{ store_dir: "{}" }}
cluster {{
 name: Triple
 listen: "{}"
 routes: ["nats-route://{}", "nats-route://{}"]
 pool_size: -1
 no_advertise: true
 compression: off
}}
"#,
        pair.client.local_addr().unwrap(),
        root.path().display(),
        ports[0],
        ports[1],
        ports[2]
    );
    let options = RoutedReplicaOptions::from_map(&nats_conf::parse(&cfg).unwrap()).unwrap();
    let [own, b, c] = [(); 3].map(|_| Arc::new(KeyPair::new_server()));
    let keys = [own.clone(), b, c];
    let pins = ControlPins {
        own,
        group: "local-test".into(),
        members: std::array::from_fn(|i| ControlMember {
            name: ["A", "B", "C"][i].into(),
            server_id: keys[i].public_key(),
            listen: ports[i],
        }),
    };
    Fixture {
        _root: root,
        options,
        pins,
        pair,
        _peers: peers,
    }
}
async fn line(s: &mut BufReader<TcpStream>) -> String {
    let mut line = String::new();
    timeout(Duration::from_secs(3), s.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    line
}
async fn unavailable(_: nats_rust_jetstream::replica::Command) -> IngressReply {
    IngressReply::Handled(Err(
        serde_json::json!({"code":503,"description":"test backend unavailable"}),
    ))
}
#[tokio::test]
async fn both_queued_connections_survive_and_core_does_not_fabricate_js_ack() {
    let f = fixture();
    let client = f.options.client_addr();
    let route = f.options.cluster().listen;
    let id = f.pins.own.public_key();
    let mut wire = BufReader::new(TcpStream::connect(client).await.unwrap());
    let mut link = BufReader::new(TcpStream::connect(route).await.unwrap());
    let (server, ch) =
        Server::start_routed_catalog_prebound(f.options, f.pins, f.pair, unavailable)
            .await
            .unwrap();
    assert_eq!(server.local_addr(), client);
    assert_eq!(ch.routes.listener_addr(), Some(route));
    for s in [&mut wire, &mut link] {
        let hello = line(s).await;
        let v: serde_json::Value =
            serde_json::from_str(hello.strip_prefix("INFO ").unwrap()).unwrap();
        assert_eq!(v["server_id"], id);
    }
    wire.get_mut().write_all(b"CONNECT {\"auth_token\":\"synthetic-local-token-not-a-secret\",\"verbose\":false}\r\nSUB local 1\r\nPUB local 2\r\nok\r\nPING\r\n").await.unwrap();
    assert_eq!(line(&mut wire).await, "MSG local 1 2\r\n");
    assert_eq!(line(&mut wire).await, "ok\r\n");
    assert_eq!(line(&mut wire).await, "PONG\r\n");
    wire.get_mut()
        .write_all(b"SUB _INBOX.a 2\r\nPUB $JS.API.STREAM.INFO.CASE _INBOX.a 0\r\n\r\n")
        .await
        .unwrap();
    assert!(line(&mut wire).await.starts_with("MSG _INBOX.a 2 "));
    let response: serde_json::Value = serde_json::from_str(&line(&mut wire).await).unwrap();
    assert_eq!(response["error"]["code"], 503);
    assert!(response.get("seq").is_none());
    wire.get_mut()
        .write_all(b"PUB events.a _INBOX.a 4\r\ndata\r\n")
        .await
        .unwrap();
    assert!(line(&mut wire).await.starts_with("MSG _INBOX.a 2 "));
    let ack: serde_json::Value = serde_json::from_str(&line(&mut wire).await).unwrap();
    assert_eq!(ack["error"]["code"], 503);
    assert!(ack.get("seq").is_none());
    server.shutdown().await.unwrap();
    assert_eq!(line(&mut wire).await, "");
    assert_eq!(line(&mut link).await, "");
    assert_eq!(std::fs::read_dir(f._root.path()).unwrap().count(), 0);
}
#[tokio::test]
async fn invalid_pair_and_wrong_key_close_both_descriptors() {
    for i in 0..3 {
        let mut f = fixture();
        let addresses: [SocketAddr; 2] = [f.options.client_addr(), f.options.cluster().listen];
        match i {
            0 => std::mem::swap(&mut f.pair.client, &mut f.pair.route),
            1 => f.pins.own = Arc::new(KeyPair::new_server()),
            _ => f.pair.route = TcpListener::bind("127.0.0.1:0").unwrap(),
        }
        assert!(
            Server::start_routed_catalog_prebound(f.options, f.pins, f.pair, unavailable)
                .await
                .is_err()
        );
        let _released = addresses.map(|a| TcpListener::bind(a).unwrap());
        assert_eq!(std::fs::read_dir(f._root.path()).unwrap().count(), 0);
    }
}

#[test]
fn full_mesh_checks_both_pins_before_suppressing_reciprocal_dials() {
    let f = fixture();
    // Pinned deployments keep the concrete NKey API.
    let key: Arc<KeyPair> = f.pins.own.clone();
    let expected = f.pins.members[1..]
        .iter()
        .filter(|peer| key.public_key() < peer.server_id)
        .map(|peer| peer.listen)
        .collect::<Vec<_>>();
    let selected = f.options.with_full_mesh(&f.pins).unwrap();
    assert_eq!(selected.cluster().seeds, expected);

    let mut other = fixture();
    other.pins.members[1].listen = other.pins.members[2].listen;
    assert!(other.options.with_full_mesh(&other.pins).is_err());
}
