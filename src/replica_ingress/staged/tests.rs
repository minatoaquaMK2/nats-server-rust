// SPDX-License-Identifier: Apache-2.0
//! Check the actual broker state and the ownership transition from inside the crate.
use super::*;
use crate::{
    config::local_candidate::{cli, fixture},
    replica_ingress::Ingress,
};
use nats_rust_routes::ControlMember;
use nkeys::KeyPair;
use std::{net::TcpListener, os::fd::AsRawFd, sync::Arc, time::Duration};

fn deployment(dir: &Path) -> (LocalReplicaOptions, RoutedListeners, ControlPins) {
    let [client, route, b, c] = [(); 4].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let ports = [&route, &b, &c].map(|s| s.local_addr().unwrap().port());
    let (file, _) = fixture(dir, ports);
    let mut cfg = Config::load(file.to_str().unwrap()).unwrap();
    let args = cli(client.local_addr().unwrap().port());
    cfg.apply(&args).unwrap();
    let Candidate::Local {
        store,
        client: addr,
        route: endpoint,
        peers,
    } = inspect_effective(&mut cfg, &args, dir).unwrap()
    else {
        panic!("local profile required")
    };
    cfg.store_dir = store;
    // The greater key never dials. No remote member is required in this test.
    let mut keys = [(); 3].map(|_| Arc::new(KeyPair::new_server()));
    keys.sort_by_key(|k| std::cmp::Reverse(k.public_key()));
    let addresses = [endpoint, peers[0], peers[1]];
    let pins = ControlPins {
        own: keys[0].clone(),
        group: "test-local".into(),
        members: std::array::from_fn(|i| ControlMember {
            name: ["A", "B", "C"][i].into(),
            listen: addresses[i].into(),
            server_id: keys[i].public_key(),
        }),
    };
    (
        LocalReplicaOptions {
            cfg,
            client: addr,
            route: endpoint,
            peers,
        },
        RoutedListeners { client, route },
        pins,
    )
}

async fn observe(server: &Server, check: impl Fn(&Ingress) -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            {
                let broker = server.state.lock().unwrap();
                assert!(!broker.jetstream.has_accounts());
                let ingress = broker.replica.as_ref().unwrap();
                assert_eq!(broker.info()["jetstream"], ingress.advertised());
                if check(ingress) {
                    return;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ingress failed to change state");
}

#[tokio::test]
async fn handoff_retains_descriptors_and_quorum_loss_revokes_only_jetstream() {
    let dir = tempfile::tempdir().unwrap();
    let (options, listeners, pins) = deployment(dir.path());
    let fd = listeners.route.as_raw_fd();
    let id = pins.own.public_key();
    let client_addr = options.client_addr();
    let route_addr = options.route_addr();
    let (server, handoff) = options.start_core(id.clone(), listeners).await.unwrap();
    assert_eq!(handoff.listener().as_raw_fd(), fd);
    assert_eq!(server.local_addr(), client_addr.into());
    {
        let b = server.state.lock().unwrap();
        assert!(b.cfg.jetstream && b.cfg.accounts[crate::auth::DEFAULT_ACCOUNT].jetstream);
        assert!(!b.jetstream.has_accounts());
        assert!(b.routes.is_none() && matches!(b.replica, Some(Ingress::Waiting)));
        assert_eq!(b.info()["server_id"], id);
        assert_eq!(b.info()["jetstream"], false);
    }
    let (hint, quorum) = watch::channel(false);
    let channel = handoff
        .attach(
            pins.into(),
            quorum,
            |_| async { IngressReply::Unresolved },
            watch::channel(CatalogSubjects::default()).1,
        )
        .await
        .unwrap();
    assert_eq!(channel.routes.listener_addr(), Some(route_addr.into()));
    observe(&server, |s| {
        matches!(
            s,
            Ingress::Enrolled {
                advertised: false,
                ..
            }
        )
    })
    .await;
    hint.send(true).unwrap();
    observe(&server, Ingress::advertised).await;
    hint.send(false).unwrap();
    observe(&server, |s| !s.advertised()).await;
    drop(hint);
    observe(&server, |s| matches!(s, Ingress::Waiting)).await;
    assert_eq!(server.state.lock().unwrap().id, id);
    assert!(!dir.path().join("store").exists());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_identity_or_swapped_listeners_never_start_a_broker() {
    let dir = tempfile::tempdir().unwrap();
    for swap in [false, true] {
        let (options, mut pair, pins) = deployment(dir.path());
        let id = if swap {
            std::mem::swap(&mut pair.client, &mut pair.route);
            pins.own.public_key()
        } else {
            KeyPair::new_user().public_key()
        };
        assert!(options.start_core(id, pair).await.is_err());
        assert!(!dir.path().join("store").exists());
    }
}

#[test]
fn full_mesh_validates_both_seeds_before_selecting_one_dialer_per_pair() {
    let dir = tempfile::tempdir().unwrap();
    let (options, _pair, mut pins) = deployment(dir.path());
    let mut cfg = options.cfg.cluster.unwrap();
    let routes = cfg.seeds.clone();
    for invalid in [
        vec![routes[0]],
        vec![routes[1]; 2],
        vec![routes[0], cfg.listen],
    ] {
        cfg.seeds = invalid.clone();
        assert!(super::super::activation::select_dialers(&mut cfg, &pins).is_err());
        assert_eq!(cfg.seeds, invalid);
    }
    cfg.seeds = routes.clone();
    super::super::activation::select_dialers(&mut cfg, &pins).unwrap();
    assert!(cfg.seeds.is_empty());
    // Reorder a valid mesh. The per-peer decision only depends on the keys.
    let other_key = Arc::new(KeyPair::new_server());
    let other = other_key.public_key();
    let original = pins.own.public_key();
    pins.members[1].server_id = other.clone();
    cfg.seeds = routes.clone();
    super::super::activation::select_dialers(&mut cfg, &pins).unwrap();
    let a_dials_b = cfg.seeds.contains(&routes[0]);
    cfg.listen = routes[0];
    cfg.seeds = vec![routes[1], pins.members[0].listen];
    pins.own = other_key;
    super::super::activation::select_dialers(&mut cfg, &pins).unwrap();
    assert_ne!(a_dials_b, cfg.seeds.contains(&pins.members[0].listen));
    assert_eq!(a_dials_b, original < other);
}
