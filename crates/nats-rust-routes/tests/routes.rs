mod common;
use common::*;
use nats_rust_routes::Routes;
use tokio::{
    sync::mpsc,
    time::{sleep, Duration},
};

#[tokio::test]
async fn account_wildcards_headers_and_reference_counts() {
    let (a, mut first) = node(config('A')).await;
    a.subscribe("$G", "inbox.*", None);
    a.subscribe("$G", "inbox.*", None);
    a.subscribe("RED", "msg.>", Some("group"));
    let mut cb = config('B');
    cb.seeds.push(a.local_addr());
    let (b, mut second) = node(cb).await;
    b.subscribe("BLUE", "msg.>", None);
    until(|| b.has_interest("$G", "inbox.1") && a.has_interest("BLUE", "msg.foo")).await;
    assert_eq!(b.peers()[0].subscriptions, 2);
    assert_eq!(a.count(), 1);
    assert_eq!(b.count(), 1);
    assert!(!b.has_interest("$G", "inbox.1.more"));
    assert!(!b.has_interest("RED", "msg"));
    assert!(!b.has_interest("BLUE", "msg.hi"));
    assert!(!b.publish(publication("msg.hi")));
    let mut red = publication("msg.foo.bar");
    red.account = "RED".into();
    red.headers = "NATS/1.0\r\nX-Test: true\r\n\r\n".into();
    red.reply = Some("response.1".into());
    assert!(b.publish(red.clone()));
    red.queues.push("group".into());
    assert_eq!(next(&mut first).await, red);
    assert!(!b.publish_skipping(red.clone(), &["group".into()]));
    let mut blue = publication("msg.hi");
    blue.account = "BLUE".into();
    assert!(a.publish(blue.clone()));
    assert_eq!(next(&mut second).await, blue);
    a.unsubscribe("$G", "inbox.*", None);
    a.subscribe("$G", "marker", None);
    until(|| b.has_interest("$G", "marker")).await;
    assert!(b.publish(publication("inbox.1")));
    assert_eq!(next(&mut first).await, publication("inbox.1"));
    a.unsubscribe("$G", "inbox.*", None);
    until(|| !b.has_interest("$G", "inbox.1")).await;
    assert!(!b.publish(publication("inbox.1")));
    a.shutdown();
    until(|| b.count() == 0).await;
    assert!(!b.has_interest("RED", "msg.foo"));
}

#[tokio::test]
async fn weighted_group_selection_and_plain_interest_coalesce() {
    let (a, _in1) = node(config('A')).await;
    let dial = |c| {
        let mut cfg = config(c);
        cfg.seeds.push(a.local_addr());
        node(cfg)
    };
    let (b, mut in2) = dial('B').await;
    let (c, mut in3) = dial('C').await;
    b.subscribe("$G", "jobs.*", Some("q"));
    b.subscribe("$G", "jobs.*", Some("q"));
    b.subscribe("$G", "jobs.>", None);
    b.subscribe("$G", "jobs.marker", None);
    c.subscribe("$G", "jobs.*", Some("q"));
    c.subscribe("$G", "c.marker", None);
    until(|| {
        a.has_interest("$G", "jobs.marker")
            && a.has_interest("$G", "c.marker")
            && a.peers()
                .iter()
                .any(|peer| peer.server_name == "RUST_B" && peer.subscriptions == 3)
            && a.peers()
                .iter()
                .any(|peer| peer.server_name == "RUST_C" && peer.subscriptions == 2)
    })
    .await;
    const COUNT: usize = 128;
    for i in 0..COUNT {
        let mut p = publication("jobs.send");
        p.reply = Some(format!("answer.{i}"));
        assert!(a.publish(p));
    }
    let mut selected = Vec::new();
    for _ in 0..COUNT {
        let p = next(&mut in2).await;
        if !p.queues.is_empty() {
            selected.push(p.reply.unwrap());
        }
    }
    for _ in selected.len()..COUNT {
        let p = next(&mut in3).await;
        assert_eq!(p.queues, ["q"]);
        selected.push(p.reply.unwrap());
    }
    selected.sort();
    selected.dedup();
    assert_eq!(selected.len(), COUNT);
    assert!(in2.try_recv().is_err() && in3.try_recv().is_err());
    assert!(a.publish_skipping(publication("jobs.send"), &["q".into()]));
    assert_eq!(next(&mut in2).await, publication("jobs.send"));
    let local = std::collections::HashMap::from([("q".into(), 2)]);
    for _ in 0..32 {
        let (sent, groups) = a.publish_weighted(publication("jobs.send"), &local);
        assert!(sent);
        let ordinary = next(&mut in2).await;
        if groups.contains("q") {
            if ordinary.queues.is_empty() {
                assert_eq!(next(&mut in3).await.queues, ["q"]);
            } else {
                assert_eq!(ordinary.queues, ["q"]);
            }
        } else {
            assert!(ordinary.queues.is_empty());
        }
    }
    assert!(in2.try_recv().is_err() && in3.try_recv().is_err());
}

#[tokio::test]
async fn reconnect_replays_existing_local_interest() {
    let (a, _in1) = node(config('A')).await;
    let addr = a.local_addr();
    let mut cb = config('B');
    cb.seeds = vec![addr, addr];
    let (b, mut in2) = node(cb).await;
    b.subscribe("$G", "foo", None);
    until(|| a.has_interest("$G", "foo")).await;
    a.shutdown();
    until(|| b.count() == 0).await;
    let mut ca = config('C');
    ca.listen = addr;
    let (replacement, _in3) = node(ca).await;
    until(|| replacement.has_interest("$G", "foo")).await;
    assert_eq!(b.count(), 1);
    assert_eq!(b.peers()[0].server_name, "RUST_C");
    assert!(replacement.publish(publication("foo")));
    assert_eq!(next(&mut in2).await, publication("foo"));
}

#[tokio::test]
async fn non_loopback_and_mismatched_cluster_rejected() {
    let mut cfg = config('A');
    cfg.listen = "0.0.0.0:0".parse().unwrap();
    assert!(Routes::start(cfg, mpsc::unbounded_channel().0)
        .await
        .is_err());
    let (a, _in1) = node(config('A')).await;
    let mut cfg = config('B');
    cfg.cluster_name = "OTHER".into();
    cfg.seeds.push(a.local_addr());
    let (b, _in2) = node(cfg).await;
    sleep(Duration::from_millis(450)).await;
    assert_eq!(a.count(), 0);
    assert_eq!(b.count(), 0);
}

#[tokio::test]
async fn leaf_global_only_and_local_queue_priority() {
    let link = |id, listener, remotes| {
        let base = config(id);
        nats_rust_routes::LeafConfig {
            server_id: base.server_id,
            server_name: base.server_name,
            listen: listener,
            remotes,
            max_payload: base.max_payload,
        }
    };
    let (tx, mut hub_in) = mpsc::unbounded_channel();
    let (tx2, mut spoke_in) = mpsc::unbounded_channel();
    let hub = Routes::start_leaf(link('A', Some("127.0.0.1:0".parse().unwrap()), vec![]), tx)
        .await
        .unwrap();
    let spoke = Routes::start_leaf(link('B', None, vec![hub.local_addr()]), tx2)
        .await
        .unwrap();
    assert!(hub.is_leaf() && spoke.is_leaf());
    assert!(spoke.listener_addr().is_none());
    hub.subscribe("RED", "x.private", None);
    hub.subscribe("$G", "x.*", Some("q"));
    spoke.subscribe("$G", "y.>", None);
    until(|| spoke.has_interest("$G", "x.foo") && hub.has_interest("$G", "y.foo")).await;
    assert!(!spoke.has_interest("RED", "x.private"));
    let mut wrong = publication("x.private");
    wrong.account = "RED".into();
    assert!(!spoke.publish(wrong));
    let local = std::collections::HashMap::from([("q".into(), 1)]);
    for _ in 0..8 {
        let (sent, groups) = spoke.publish_weighted(publication("x.a"), &local);
        assert!(!sent && groups.is_empty());
    }
    assert!(spoke.publish(publication("x.b")));
    let msg = next(&mut hub_in).await;
    assert_eq!(msg.subject, "x.b");
    assert_eq!(msg.queues, ["q"]);
    assert!(hub.publish(publication("y.reply")));
    assert_eq!(next(&mut spoke_in).await, publication("y.reply"));
    hub.unsubscribe("$G", "x.*", Some("q"));
    until(|| !spoke.has_interest("$G", "x.foo")).await;
    assert!(
        Routes::start_leaf(link('C', None, vec![]), mpsc::unbounded_channel().0)
            .await
            .is_err()
    );
    assert!(Routes::start_leaf(
        link('C', Some(hub.local_addr()), vec![hub.local_addr()]),
        mpsc::unbounded_channel().0
    )
    .await
    .is_err());
}

#[tokio::test]
async fn client_discovery_initial_and_disconnect_updates() {
    let (tx, _rx) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();
    let a = Routes::start_advertised(config('A'), tx, "127.0.0.1:4100".parse().unwrap())
        .await
        .unwrap();
    let mut cfg = config('B');
    cfg.seeds.push(a.local_addr());
    let mut updates = a.changes();
    assert_eq!(a.connect_urls(), ["127.0.0.1:4100"]);
    let b = Routes::start_advertised(cfg, tx2, "127.0.0.1:4200".parse().unwrap())
        .await
        .unwrap();
    until(|| a.connect_urls().len() == 2 && b.connect_urls().len() == 2).await;
    assert!(updates.has_changed().unwrap());
    updates.borrow_and_update();
    assert_eq!(a.connect_urls(), ["127.0.0.1:4100", "127.0.0.1:4200"]);
    assert_eq!(b.connect_urls(), ["127.0.0.1:4200", "127.0.0.1:4100"]);
    b.shutdown();
    until(|| a.connect_urls().len() == 1).await;
    assert!(updates.has_changed().unwrap());
}

#[tokio::test]
async fn gateways_use_reciprocal_links_and_hide_reply_prefixes() {
    let gw = |ch, remote| {
        let c = config(ch);
        nats_rust_routes::GatewayConfig {
            server_id: c.server_id,
            server_name: c.server_name,
            name: format!("G{ch}"),
            listen: c.listen,
            max_payload: c.max_payload,
            remote,
        }
    };
    let (tx, mut a_rx) = mpsc::unbounded_channel();
    let a = Routes::start_gateway(gw('A', None), tx).await.unwrap();
    let (tx, mut b_rx) = mpsc::unbounded_channel();
    let b = Routes::start_gateway(gw('B', Some(("GA".into(), a.local_addr()))), tx)
        .await
        .unwrap();
    a.subscribe("$G", "call", None);
    b.subscribe("$G", "_INBOX.*", None);
    b.subscribe("RED", "red", None);
    until(|| {
        a.count() == 2
            && b.count() == 2
            && a.has_interest("$G", "_INBOX.a")
            && b.has_interest("$G", "call")
    })
    .await;
    assert!(!a.has_interest("RED", "red"));
    assert!(a.peers().iter().all(|p| p.gateway == "GB"));
    let mut call = publication("call");
    call.reply = Some("_INBOX.a".into());
    assert!(b.publish(call.clone()));
    assert_eq!(next(&mut a_rx).await, call);
    let response = publication("_INBOX.a");
    assert!(a.publish(response.clone()));
    assert_eq!(next(&mut b_rx).await, response);
    b.shutdown();
    until(|| a.count() == 0).await;
    assert!(!a.has_interest("$G", "_INBOX.a"));
}

#[tokio::test]
async fn single_seed_discovers_direct_links_that_outlive_the_seed() {
    let (seed, _) = node(config('A')).await;
    let addr = seed.local_addr();
    let mut bc = config('B');
    bc.seeds.push(addr);
    let (b, mut first) = node(bc).await;
    b.subscribe("$G", "from.c", None);
    until(|| seed.has_interest("$G", "from.c")).await;
    let mut cc = config('C');
    cc.seeds.push(addr);
    let (c, mut second) = node(cc).await;
    c.subscribe("$G", "from.b", None);
    until(|| {
        seed.count() == 2
            && b.count() == 2
            && c.count() == 2
            && b.has_interest("$G", "from.b")
            && c.has_interest("$G", "from.c")
    })
    .await;
    let induced = b
        .peers()
        .into_iter()
        .find(|p| p.server_name == "RUST_C")
        .unwrap();
    assert!(induced.dialed);
    assert!(!induced.configured);
    assert!(b
        .peers()
        .iter()
        .any(|p| p.configured && p.server_name == "RUST_A"));
    seed.shutdown();
    until(|| b.count() == 1 && c.count() == 1).await;
    for _ in 0..8 {
        assert!(b.publish(publication("from.b")));
        assert_eq!(next(&mut second).await, publication("from.b"));
        assert!(c.publish(publication("from.c")));
        assert_eq!(next(&mut first).await, publication("from.c"));
    }
    let mut replacement = config('D');
    replacement.listen = addr;
    let (replacement, _) = node(replacement).await;
    until(|| {
        b.count() == 2
            && c.count() == 2
            && replacement.count() == 2
            && replacement.has_interest("$G", "from.c")
            && replacement.has_interest("$G", "from.b")
    })
    .await;
    assert!(b
        .peers()
        .iter()
        .any(|p| p.rid == induced.rid && p.server_name == "RUST_C"));
}

#[tokio::test]
async fn generated_names_converge_and_static_name_wins() {
    for supplied in ["", "A", "B"] {
        let mut first = config('A');
        let mut second = config('B');
        if supplied != "A" {
            first.cluster_name.clear();
        }
        if supplied != "B" {
            second.cluster_name.clear();
        }
        let (a, mut reader) = node(first).await;
        a.subscribe("$G", "test", None);
        second.seeds.push(a.local_addr());
        let (b, _) = node(second).await;
        until(|| a.count() == 1 && b.has_interest("$G", "test")).await;
        assert_eq!(a.cluster_name(), b.cluster_name());
        if supplied.is_empty() {
            assert_eq!(a.cluster_name().len(), 22);
        } else {
            assert_eq!(a.cluster_name(), "TESTCLUSTER");
        }
        assert!(b.publish(publication("test")));
        assert_eq!(next(&mut reader).await, publication("test"));
    }
}

#[tokio::test]
async fn local_advertisements_and_suppression() {
    use nats_rust_routes::RouteOptions;
    for suppressed in [false, true] {
        let mut first = config('A');
        first.cluster_name.clear();
        let options = RouteOptions {
            no_advertise: suppressed,
            client_advertise: Some("127.0.0.1:5401".parse().unwrap()),
            cluster_advertise: Some("127.0.0.1:0".parse().unwrap()),
            ..Default::default()
        };
        let (tx, _) = mpsc::unbounded_channel();
        let a = Routes::start_with_options(first, tx, "127.0.0.1:5400".parse().unwrap(), options)
            .await
            .unwrap();
        assert!(a.client_connect_urls().is_empty());
        let mut second = config('B');
        second.seeds.push(a.local_addr());
        let (tx, _) = mpsc::unbounded_channel();
        let b = Routes::start_advertised(second, tx, "127.0.0.1:5402".parse().unwrap())
            .await
            .unwrap();
        a.subscribe("$G", "probe", None);
        until(|| b.has_interest("$G", "probe")).await;
        if suppressed {
            assert!(a.client_connect_urls().is_empty());
            assert!(b.client_connect_urls().is_empty());
        } else {
            assert_eq!(
                a.client_connect_urls(),
                ["127.0.0.1:5401", "127.0.0.1:5402"]
            );
            assert_eq!(
                b.client_connect_urls(),
                ["127.0.0.1:5402", "127.0.0.1:5401"]
            );
        }
    }
}

#[tokio::test]
async fn pooled_routes_isolate_accounts_while_replaying_subscriptions() {
    use nats_rust_routes::RouteOptions;
    let opts = RouteOptions {
        pool_size: Some(3),
        pinned_accounts: vec!["$SYS".into(), "P".into()],
        ..Default::default()
    };
    let client = "127.0.0.1:0".parse().unwrap();
    let (tx, _) = mpsc::unbounded_channel();
    let a = Routes::start_with_options(config('A'), tx, client, opts.clone())
        .await
        .unwrap();
    let addr = a.local_addr();
    let mut bc = config('B');
    bc.seeds.push(addr);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let b = Routes::start_with_options(bc, tx, client, opts.clone())
        .await
        .unwrap();
    let names = ["A", "B", "C", "E", "G", "P"];
    for account in names {
        b.subscribe(account, "jobs.*", None);
    }
    until(|| {
        a.count() == 5 && b.count() == 5 && names.iter().all(|name| a.has_interest(name, "jobs.x"))
    })
    .await;
    for account in names {
        let mut p = publication("jobs.x");
        p.account = account.into();
        assert!(a.publish(p.clone()));
        assert_eq!(next(&mut rx).await, p);
    }
    let mut bucket_counts = a
        .peers()
        .into_iter()
        .filter(|p| p.account.is_none())
        .map(|p| p.out_msgs)
        .collect::<Vec<_>>();
    bucket_counts.sort();
    assert_eq!(bucket_counts, [1, 2, 2]);
    assert!(a
        .peers()
        .iter()
        .any(|p| p.account.as_deref() == Some("P") && p.out_msgs == 1));
    assert!(a
        .peers()
        .iter()
        .any(|p| p.account.as_deref() == Some("$SYS") && p.out_msgs == 0));
    a.shutdown();
    until(|| b.count() == 0).await;
    let mut replacement = config('C');
    replacement.listen = addr;
    let (tx, _) = mpsc::unbounded_channel();
    let c = Routes::start_with_options(replacement, tx, client, opts)
        .await
        .unwrap();
    until(|| {
        c.count() == 5 && b.count() == 5 && names.iter().all(|name| c.has_interest(name, "jobs.x"))
    })
    .await;
    b.unsubscribe("P", "jobs.*", None);
    until(|| !c.has_interest("P", "jobs.x")).await;
    assert!(c.has_interest("C", "jobs.x"));
    let mut p = publication("jobs.x");
    p.account = "C".into();
    assert!(c.publish(p.clone()));
    assert_eq!(next(&mut rx).await, p);
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn different_widths_choose_receiver_lanes_and_legacy_uses_one_socket() {
    use nats_rust_routes::RouteOptions;
    let client = "127.0.0.1:0".parse().unwrap();
    for (left, right) in [
        (Some(2), Some(3)),
        (Some(4), Some(2)),
        (None, Some(3)),
        (Some(3), None),
    ] {
        let (tx, mut inbound_a) = mpsc::unbounded_channel();
        let first = RouteOptions {
            pool_size: left,
            ..Default::default()
        };
        let a = Routes::start_with_options(config('A'), tx, client, first)
            .await
            .unwrap();
        let mut bc = config('B');
        bc.seeds.push(a.local_addr());
        let (tx, mut inbound_b) = mpsc::unbounded_channel();
        let second = RouteOptions {
            pool_size: right,
            ..Default::default()
        };
        let b = Routes::start_with_options(bc, tx, client, second)
            .await
            .unwrap();
        let width = left.zip(right).map(|(x, y)| x.max(y)).unwrap_or(1);
        let accounts = ["A", "B", "C", "E", "G", "P"];
        for name in accounts {
            a.subscribe(name, "from.b", None);
            b.subscribe(name, "from.a", None);
        }
        until(|| {
            b.count() == width
                && a.count() == width
                && accounts
                    .iter()
                    .all(|name| a.has_interest(name, "from.a") && b.has_interest(name, "from.b"))
        })
        .await;
        for name in accounts {
            let mut first = publication("from.a");
            first.account = name.into();
            assert!(a.publish(first.clone()));
            assert_eq!(next(&mut inbound_b).await, first);
            let mut second = publication("from.b");
            second.account = name.into();
            assert!(b.publish(second.clone()));
            assert_eq!(next(&mut inbound_a).await, second);
        }
    }
}

#[tokio::test]
async fn pooled_single_seed_joins_all_lanes_and_survives_seed_loss() {
    use nats_rust_routes::RouteOptions;
    let options = RouteOptions {
        pool_size: Some(3),
        pinned_accounts: vec!["$SYS".into(), "P".into()],
        ..Default::default()
    };
    let client = "127.0.0.1:0".parse().unwrap();
    let (tx, _) = mpsc::unbounded_channel();
    let seed = Routes::start_with_options(config('A'), tx, client, options.clone())
        .await
        .unwrap();
    let mut all = Vec::new();
    for name in ['B', 'C', 'D'] {
        let mut cfg = config(name);
        cfg.seeds.push(seed.local_addr());
        let (tx, rx) = mpsc::unbounded_channel();
        let routes = Routes::start_with_options(cfg, tx, client, options.clone())
            .await
            .unwrap();
        for account in ["A", "C", "G", "P"] {
            routes.subscribe(account, &format!("jobs.{name}"), None);
        }
        all.push((routes, rx));
    }
    until(|| seed.count() == 15 && all.iter().all(|(server, _)| server.count() == 15)).await;
    seed.shutdown();
    until(|| all.iter().all(|(server, _)| server.count() == 10)).await;
    for (i, name) in ['B', 'C', 'D'].into_iter().enumerate() {
        for j in 0..3 {
            if i == j {
                continue;
            }
            for account in ["A", "C", "G", "P"] {
                let mut p = publication(&format!("jobs.{name}"));
                p.account = account.to_string();
                until(|| all[j].0.has_interest(account, &p.subject)).await;
                assert!(all[j].0.publish(p.clone()));
                assert_eq!(next(&mut all[i].1).await, p);
            }
        }
    }
}
