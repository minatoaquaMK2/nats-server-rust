// SPDX-License-Identifier: Apache-2.0
//! Single-process read points observed on pinned v2.15.4. Register and remove
//! in a controlled order, without sleeps, sockets or a second statistics read.
use super::*;
use crate::{auth::Listener, config::Config, proto::Connect};
use tokio::sync::mpsc;

fn setup() -> (Broker, u64) {
    let text = r#"
        system_account: SYS
        accounts {
          SYS: { users: [{user: audit, password: fixture}] }
          A: { users: [{user: alpha, password: fixture}] }
          B: { users: [{user: beta, password: fixture}] }
        }
    "#;
    let cfg = Config::from_map(&nats_conf::parse(text).unwrap()).unwrap();
    let mut b = Broker::new(cfg, "TEST".into()).unwrap();
    let observer = register(&mut b);
    login(&mut b, observer, "audit");
    (b, observer)
}

fn register(b: &mut Broker) -> u64 {
    let addr = "127.0.0.1:4222".parse().unwrap();
    let (tx, _rx) = mpsc::unbounded_channel();
    b.register(Client::new(addr, addr, tx, 65536, false, false))
        .unwrap()
        .0
}

fn login(b: &mut Broker, id: u64, user: &str) {
    let cfg = b.cfg.clone();
    let opts = Connect {
        user: user.into(),
        pass: "fixture".into(),
        verbose: false,
        ..Default::default()
    };
    let principal = cfg
        .auth_for(Listener::Tcp)
        .authenticate(&opts, "", Listener::Tcp);
    assert!(b.connect(id, opts, principal, &cfg));
}

fn read(b: &Broker, id: u64, op: &str) -> Value {
    let req = Publication {
        subject: format!("$SYS.REQ.SERVER.PING.{op}"),
        reply: Some("_INBOX.read".into()),
        payload: bytes::Bytes::from_static(b"{}"),
        headers: Default::default(),
    };
    let Some(Answer::Emit(response)) = answer(b, id, &req) else {
        panic!("no reply to {op}")
    };
    response
}

fn clients(b: &Broker, id: u64) -> Vec<u64> {
    let v = read(b, id, "CONNZ");
    let rows = v["data"]["connections"].as_array().unwrap();
    assert_eq!(v["data"]["num_connections"], rows.len());
    rows.iter()
        .map(|row| row["cid"].as_u64().unwrap())
        .collect()
}

fn check(b: &Broker, id: u64, connections: u64, accounts: u64, total: u64) {
    let response = read(b, id, "STATSZ");
    let stats = &response["statsz"];
    assert_eq!(stats["connections"], connections);
    assert_eq!(stats["active_accounts"], accounts);
    assert_eq!(stats["active_servers"], 1);
    assert_eq!(stats["total_connections"], total);
}

#[test]
fn connz_and_statsz_read_independent_snapshots() {
    let (mut b, observer) = setup();
    let closed = register(&mut b);
    b.remove(closed);
    assert_eq!(clients(&b, observer), [observer]);
    check(&b, observer, 1, 1, 2);

    let snapshot = clients(&b, observer);
    let peer = register(&mut b);
    check(&b, observer, 2, 2, 3);
    assert_eq!(snapshot, [observer]);
    assert_eq!(clients(&b, observer), [observer, peer]);
    b.remove(peer);
    check(&b, observer, 1, 1, 3);
}

#[test]
fn pending_connections_share_the_default_account_until_login() {
    let (mut b, observer) = setup();
    let first = register(&mut b);
    let other = register(&mut b);
    check(&b, observer, 3, 2, 3);
    login(&mut b, first, "audit");
    check(&b, observer, 3, 2, 3);
    login(&mut b, other, "audit");
    check(&b, observer, 3, 1, 3);
    b.remove(first);
    check(&b, observer, 2, 1, 3);
}

#[test]
fn an_account_leaves_statsz_only_after_its_last_client_exits() {
    let (mut b, observer) = setup();
    let a = register(&mut b);
    login(&mut b, a, "alpha");
    let a2 = register(&mut b);
    login(&mut b, a2, "alpha");
    let other = register(&mut b);
    login(&mut b, other, "beta");
    assert_eq!(clients(&b, observer), [observer, a, a2, other]);
    check(&b, observer, 4, 3, 4);
    b.remove(a);
    check(&b, observer, 3, 3, 4);
    b.remove(a2);
    check(&b, observer, 2, 2, 4);
    b.remove(other);
    assert_eq!(clients(&b, observer), [observer]);
    check(&b, observer, 1, 1, 4);
}
