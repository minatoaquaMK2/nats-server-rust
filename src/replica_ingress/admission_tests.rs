// SPDX-License-Identifier: Apache-2.0
//! Drive broker dispatch and the bounded ingress queue without TCP, timers or a child process.
use super::*;
use crate::{broker::Client, proto::Command as WireCommand};
use bytes::Bytes;
use nats_rust_jetstream::replica::Replica;

fn subjects() -> CatalogSubjects {
    let mut catalog = Replica::catalog();
    catalog.apply(1, &Command::Create {
        name: "ORDERS".into(),
        config: json!({"name":"ORDERS","num_replicas":3,"storage":"file","subjects":["events.>"]}),
    }).unwrap();
    catalog.catalog_subjects()
}

fn broker(ingress: Ingress) -> (Broker, mpsc::UnboundedReceiver<Bytes>) {
    let mut broker = Broker::new(Config::default(), "A".into()).unwrap();
    broker.replica = Some(ingress);
    let address = "127.0.0.1:4222".parse().unwrap();
    let (send, recv) = mpsc::unbounded_channel();
    let mut client = Client::new(address, address, send, 1 << 16, false, false);
    client.connected = true;
    client.opts.verbose = false;
    client.opts.no_responders = true;
    client.opts.headers = true;
    broker.clients.insert(7, client);
    assert!(broker.handle(
        7,
        WireCommand::Sub {
            pattern: "_INBOX.test".into(),
            sid: "inbox".into(),
            queue: None,
        }
    ));
    (broker, recv)
}

fn request(subject: &str) -> Publication {
    Publication {
        subject: subject.into(),
        reply: Some("_INBOX.test".into()),
        headers: Bytes::new(),
        payload: Bytes::from_static(b"{}"),
    }
}

fn error(recv: &mut mpsc::UnboundedReceiver<Bytes>) -> Value {
    let bytes = recv
        .try_recv()
        .expect("publisher must receive an explicit 503");
    let frame = std::str::from_utf8(&bytes).unwrap();
    let (line, body) = frame.split_once("\r\n").unwrap();
    assert!(line.starts_with("MSG _INBOX.test inbox "));
    let body: Value = serde_json::from_str(body).unwrap();
    assert_eq!(body["error"]["code"], 503);
    assert_eq!(body["error"]["err_code"], 10008);
    for key in ["stream", "seq", "success"] {
        assert!(body.get(key).is_none(), "success field {key} in {body}");
    }
    body
}

#[test]
fn waiting_rejects_api_and_data_without_reserving_work_or_shadowing_core() {
    let (mut broker, mut replies) = broker(Ingress::Waiting);
    assert_eq!(broker.info()["jetstream"], false);
    for subject in [
        "$JS.API.INFO",
        "$JS.API.STREAM.CREATE.ORDERS",
        "$JS.API.STREAM.MSG.GET.ORDERS",
        "$JS.API.UNSUPPORTED",
        "orders.new",
    ] {
        assert!(broker.handle(7, WireCommand::Pub(request(subject))));
        let body = error(&mut replies);
        assert_eq!(body["type"].is_string(), subject.starts_with("$JS.API."));
    }
    for name in [
        "rpc.sum",
        "_INBOX.test",
        "_R_.token",
        "$SYS.REQ.SERVER.PING",
    ] {
        let rpc = request(name);
        assert!(!enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &rpc, true));
    }
    let mut marked = request("orders.new");
    for name in [
        "Nats-Msg-Id",
        "nAtS-eXpEcTeD-StReAm",
        "Nats-Expected-Last-Sequence",
    ] {
        marked.headers = format!("NATS/1.0\r\n{name}: x\r\n\r\n").into();
        assert!(enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &marked, true));
        error(&mut replies);
    }
    marked.headers = Bytes::from_static(b"NATS/1.0\r\nX-Comment: Nats-Msg-Id\r\n\r\n");
    assert!(!enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &marked, true));
    let api = request("$JS.API.INFO");
    assert!(!enqueue(&mut broker, 7, "OTHER", &api, false));
    assert!(!enqueue(&mut broker, 123, DEFAULT_ACCOUNT, &api, false));
    broker.clients.get_mut(&7).unwrap().connected = false;
    assert!(!enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &api, false));
    assert!(replies.try_recv().is_err());
    assert!(matches!(broker.replica, Some(Ingress::Waiting)));
    assert!(!broker.jetstream.has_accounts());
}

#[tokio::test]
async fn full_queue_rejects_known_stream_even_with_core_interest() {
    let (queue, rx) = mpsc::channel(1);
    let (_sender, known) = tokio::sync::watch::channel(subjects());
    let (mut broker, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    let mut busy = request("events.busy");
    busy.reply = None;
    assert!(enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &busy, false));
    assert_eq!(rx.len(), 1);
    // The stream already exists. A normal Core request must still reach
    // its responder without a synthetic status, even under backpressure.
    enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &request("rpc.call"), true);
    assert!(replies.try_recv().is_err());
    enqueue(
        &mut broker,
        7,
        DEFAULT_ACCOUNT,
        &request("events.order"),
        true,
    );
    assert_eq!(rx.len(), 1);
    broker.replica.take();
    serve(
        rx,
        Box::new(|_| Box::pin(async { IngressReply::Unresolved })),
        true,
        Arc::new(std::sync::Mutex::new(broker)),
    )
    .await;
    error(&mut replies);
    assert!(replies.try_recv().is_err());
}

#[tokio::test]
async fn failed_barrier_rejects_the_whole_pending_batch_despite_stale_info() {
    let (queue, rx) = mpsc::channel(8);
    let (changed, known) = tokio::sync::watch::channel(CatalogSubjects::default());
    let (mut broker, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert_eq!(broker.info()["jetstream"], true);
    changed.send_replace(subjects());
    let mut silent = request("events.busy");
    silent.reply = None;
    assert!(enqueue(&mut broker, 7, DEFAULT_ACCOUNT, &silent, false));
    for subject in ["events.order", "$JS.API.STREAM.INFO.ORDERS", "rpc.sum"] {
        assert!(enqueue(
            &mut broker,
            7,
            DEFAULT_ACCOUNT,
            &request(subject),
            true
        ));
    }
    assert_eq!(rx.len(), 4);
    assert!(replies.try_recv().is_err());
    broker.replica.take();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = calls.clone();
    let handler: Handler = Box::new(move |op| {
        assert!(matches!(op, Command::Publish { subject, .. } if subject == "events.busy"));
        seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(async { IngressReply::Unresolved })
    });
    let state = Arc::new(std::sync::Mutex::new(broker));
    serve(rx, handler, true, state.clone()).await;
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert!(error(&mut replies).get("type").is_none());
    assert_eq!(
        error(&mut replies)["type"],
        "io.nats.jetstream.api.v1.stream_info_response"
    );
    assert!(
        replies.try_recv().is_err(),
        "ordinary RPC got a replica reply"
    );
}

#[tokio::test]
async fn delayed_commit_cannot_reply_to_a_replacement_session() {
    let (queue, rx) = mpsc::channel(1);
    let (_sender, known) = tokio::sync::watch::channel(subjects());
    let (mut broker, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: false,
        known,
    });
    assert!(enqueue(
        &mut broker,
        7,
        DEFAULT_ACCOUNT,
        &request("events.a"),
        false
    ));
    broker.replica.take();
    broker.clients.get_mut(&7).unwrap().stop = Arc::new(Notify::new());
    let state = Arc::new(std::sync::Mutex::new(broker));
    let handler: Handler = Box::new(|_| {
        Box::pin(async { IngressReply::Handled(Ok(json!({"stream":"ORDERS","seq":1}))) })
    });
    serve(rx, handler, true, state.clone()).await;
    assert!(matches!(
        replies.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}
#[tokio::test]
async fn ordinary_consumer_create_uses_the_replica_queue_and_waits_for_commit() {
    let (queue, mut rx) = mpsc::channel(1);
    let (_updates, known) = tokio::sync::watch::channel(subjects());
    let (mut broker, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    let mut p = request("$JS.API.CONSUMER.CREATE.ORDERS.WORK");
    p.payload = json!({"stream_name":"ORDERS","config":{
        "name":"WORK","durable_name":"WORK","deliver_policy":"all","ack_policy":"explicit",
        "replay_policy":"instant","num_replicas":3,"ack_wait":0,"idle_heartbeat":0,"inactive_threshold":0
    }}).to_string().into();
    assert!(broker.handle(7, WireCommand::Pub(p)));
    assert_eq!(
        rx.len(),
        1,
        "expected replicated CREATE, immediate reply: {:?}",
        replies.try_recv()
    );
    let item = rx.try_recv().unwrap();
    let command = serde_json::to_value(item.command).unwrap();
    assert_eq!(command["Consumer"]["name"], "WORK");
    assert_eq!(
        command["Consumer"]["op"]["Create"]["config"]["num_replicas"],
        3
    );
    assert!(!command.to_string().contains("_INBOX"));
    assert!(!broker.jetstream.has_accounts());
    assert!(replies.try_recv().is_err());
}
const PULL: &str = "$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORK";
const ACK: &str = "$JS.ACK.ORDERS.WORK.1.1.1.80.0";

fn pull() -> Publication {
    let mut pull = request(PULL);
    pull.payload = Bytes::from_static(br#"{"batch":1,"expires":4999900000}"#);
    pull
}

fn double_ack() -> Publication {
    let mut ack = request(ACK);
    ack.payload = Bytes::new();
    ack
}

fn expect_status(replies: &mut mpsc::UnboundedReceiver<Bytes>) {
    let bytes = replies
        .try_recv()
        .expect("missing negative acknowledgement");
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert!(
        wire.starts_with("HMSG _INBOX.test inbox ") && wire.contains("NATS/1.0 503"),
        "nats-py ack_sync or fetch would treat an ordinary MSG as success: {wire:?}"
    );
}

#[tokio::test]
async fn unavailable_double_ack_and_fetch_never_become_successful_messages() {
    let (queue, rx) = mpsc::channel(2);
    let (_updates, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Waiting);
    for p in [pull(), double_ack()] {
        assert!(b.handle(7, WireCommand::Pub(p)));
        expect_status(&mut replies);
    }
    b.replica = Some(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    for p in [pull(), double_ack()] {
        assert!(b.handle(7, WireCommand::Pub(p)));
    }
    assert_eq!(rx.len(), 2);
    assert!(replies.try_recv().is_err());
    for p in [double_ack(), pull()] {
        assert!(b.handle(7, WireCommand::Pub(p)));
        expect_status(&mut replies);
    }
    b.replica.take();
    let handler: Handler = Box::new(|_| Box::pin(async { IngressReply::Unresolved }));
    serve(rx, handler, true, Arc::new(std::sync::Mutex::new(b))).await;
    expect_status(&mut replies);
    expect_status(&mut replies);
    assert!(replies.try_recv().is_err());
}

#[tokio::test]
async fn committed_fetch_uses_inbox_sid_and_original_wire_subject_then_empty_ack() {
    let (queue, rx) = mpsc::channel(3);
    let (_updates, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    for p in [pull(), double_ack()] {
        assert!(b.handle(7, WireCommand::Pub(p)));
    }
    assert_eq!(rx.len(), 2);
    assert!(replies.try_recv().is_err());
    b.replica.take();
    let handler: Handler = Box::new(|cmd| {
        Box::pin(async move {
            let v = serde_json::to_value(cmd).unwrap();
            assert!(!v.to_string().contains("_INBOX"));
            let op = &v["Consumer"]["op"];
            let result = if op == "Pull" {
                json!({"subject":"events.a","headers":"TkFUUy8xLjANClg6IHkNCg0K","data":"AP8=","reply":ACK})
            } else {
                assert_eq!(op["Ack"]["token"], ACK);
                json!({"acknowledged":true})
            };
            IngressReply::Handled(Ok(result))
        })
    });
    serve(rx, handler, true, Arc::new(std::sync::Mutex::new(b))).await;
    let hdr = b"NATS/1.0\r\nX: y\r\n\r\n";
    let mut expected = format!(
        "HMSG events.a inbox {ACK} {} {}\r\n",
        hdr.len(),
        hdr.len() + 2
    )
    .into_bytes();
    expected.extend_from_slice(hdr);
    expected.extend_from_slice(b"\x00\xff\r\n");
    assert_eq!(replies.try_recv().unwrap().as_ref(), expected);
    assert_eq!(
        replies.try_recv().unwrap().as_ref(),
        b"MSG _INBOX.test inbox 0\r\n\r\n"
    );
    assert!(replies.try_recv().is_err());
}
fn empty() -> IngressReply {
    IngressReply::Handled(Err(
        json!({"code":404,"err_code":10037,"description":"no message found","created":123}),
    ))
}

#[tokio::test(start_paused = true)]
async fn an_empty_pull_waits_without_polling_then_reenters_the_commit_path_once() {
    use tokio::time::{advance, Duration};
    let (queue, rx) = mpsc::channel(4);
    let (applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert!(b.handle(7, WireCommand::Pub(pull())));
    let state = Arc::new(std::sync::Mutex::new(b));
    let (sent, mut calls) = mpsc::unbounded_channel();
    let handler: Handler = Box::new(move |op| {
        assert!(matches!(op, Command::Consumer { .. }));
        sent.send(()).unwrap();
        Box::pin(async { empty() })
    });
    let worker = tokio::spawn(serve(rx, handler, true, state.clone()));
    calls.recv().await.unwrap();
    advance(Duration::from_secs(2)).await;
    assert!(
        replies.try_recv().is_err(),
        "a timed pull was answered immediately"
    );
    assert!(
        calls.try_recv().is_err(),
        "empty waits may not poll the bounded Raft log"
    );
    applied.send_modify(|_| {});
    calls.recv().await.unwrap();
    advance(Duration::from_millis(2999)).await;
    assert!(replies.try_recv().is_err());
    advance(Duration::from_millis(1)).await;
    let bytes = replies.recv().await.unwrap();
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert!(wire.ends_with("NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: 1\r\nNats-Pending-Bytes: 0\r\n\r\n\r\n"),"{wire}");
    applied.send_modify(|_| {});
    state.lock().unwrap().replica.take();
    worker.await.unwrap();
    assert!(
        calls.try_recv().is_err(),
        "timeout must not cause a delivery"
    );
}

#[tokio::test(start_paused = true)]
async fn a_disconnected_or_unsubscribed_pull_cannot_consume_a_later_publication() {
    let (queue, rx) = mpsc::channel(4);
    let (applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert!(b.handle(7, WireCommand::Pub(pull())));
    let state = Arc::new(std::sync::Mutex::new(b));
    let (sent, mut calls) = mpsc::unbounded_channel();
    let handler: Handler = Box::new(move |_| {
        sent.send(()).unwrap();
        Box::pin(async { empty() })
    });
    let worker = tokio::spawn(serve(rx, handler, true, state.clone()));
    calls.recv().await.unwrap();
    assert!(replies.try_recv().is_err());
    state
        .lock()
        .unwrap()
        .clients
        .get_mut(&7)
        .unwrap()
        .subs
        .clear();
    applied.send_modify(|_| {});
    tokio::task::yield_now().await;
    state.lock().unwrap().replica.take();
    worker.await.unwrap();
    assert!(calls.try_recv().is_err());
    assert!(replies.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn an_ambiguous_pull_is_never_automatically_retried() {
    let (queue, rx) = mpsc::channel(4);
    let (applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert!(b.handle(7, WireCommand::Pub(pull())));
    let state = Arc::new(std::sync::Mutex::new(b));
    let (sent, mut calls) = mpsc::unbounded_channel();
    let handler: Handler = Box::new(move |_| {
        sent.send(()).unwrap();
        Box::pin(async { IngressReply::Unresolved })
    });
    let worker = tokio::spawn(serve(rx, handler, true, state.clone()));
    calls.recv().await.unwrap();
    expect_status(&mut replies);
    applied.send_modify(|_| {});
    tokio::time::advance(std::time::Duration::from_secs(6)).await;
    state.lock().unwrap().replica.take();
    worker.await.unwrap();
    assert!(calls.try_recv().is_err());
    assert!(replies.try_recv().is_err());
}
#[test]
fn unsupported_pulls_and_ack_verbs_cannot_enter_the_commit_queue() {
    let (queue, rx) = mpsc::channel(4);
    let (_applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    for bad in [
        r#"{"batch":2}"#,
        r#"{"batch":0}"#,
        r#"{"expires":-1}"#,
        r#"{"expires":30000000001}"#,
        r#"{"idle_heartbeat":50}"#,
        r#"{"max_bytes":2}"#,
    ] {
        let mut p = pull();
        p.payload = Bytes::copy_from_slice(bad.as_bytes());
        assert!(b.handle(7, WireCommand::Pub(p)));
        expect_status(&mut replies);
    }
    for verb in ["-NAK", "+NXT", "+WPI", "+TERM"] {
        let mut p = double_ack();
        p.payload = Bytes::copy_from_slice(verb.as_bytes());
        assert!(b.handle(7, WireCommand::Pub(p)));
        expect_status(&mut replies);
    }
    for inbox in [None, Some("_INBOX.unsubscribed".to_owned())] {
        let mut p = pull();
        p.reply = inbox;
        assert!(b.handle(7, WireCommand::Pub(p)));
    }
    assert!(rx.is_empty());
    assert!(replies.try_recv().is_err());
    assert!(!b.jetstream.has_accounts());
}

#[test]
fn an_unavailable_ack_must_never_downgrade_to_an_empty_headerless_success() {
    let (mut b, mut replies) = broker(Ingress::Waiting);
    let client = b.clients.get_mut(&7).unwrap();
    client.opts.headers = false;
    client.opts.no_responders = false;
    for request in [double_ack(), pull()] {
        assert!(b.handle(7, WireCommand::Pub(request)));
        assert!(replies.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn a_publish_racing_an_empty_reply_is_observed_and_requires_a_fresh_barrier() {
    let (queue, rx) = mpsc::channel(2);
    let (applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert!(b.handle(7, WireCommand::Pub(pull())));
    let state = Arc::new(std::sync::Mutex::new(b));
    let (sent, mut calls) = mpsc::unbounded_channel();
    let first = std::sync::atomic::AtomicBool::new(true);
    let handler: Handler = Box::new(move |cmd| {
        use nats_rust_jetstream::replica::ConsumerOp;
        let Command::Consumer { op, .. } = cmd else {
            panic!()
        };
        sent.send(()).unwrap();
        let response = if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
            assert!(matches!(op, ConsumerOp::Pull));
            applied.send_modify(|_| {});
            empty()
        } else {
            assert!(matches!(op, ConsumerOp::ResumePull { created: 123 }));
            IngressReply::Unresolved
        };
        Box::pin(async { response })
    });
    let worker = tokio::spawn(serve(rx, handler, true, state.clone()));
    calls.recv().await.unwrap();
    calls.recv().await.unwrap();
    expect_status(&mut replies);
    state.lock().unwrap().replica.take();
    worker.await.unwrap();
    assert!(calls.try_recv().is_err());
    assert!(replies.try_recv().is_err());
}
#[test]
fn client_discovery_waits_for_the_first_pong_and_protocol_one() {
    for protocol in [0, 1] {
        let (mut broker, mut frames) = broker(Ingress::Waiting);
        Arc::make_mut(&mut broker.cfg).cluster = Some(nats_rust_routes::ServerConfig {
            server_id: "A".into(),
            server_name: "A".into(),
            cluster_name: "triple".into(),
            listen: "10.77.0.11:6222".parse().unwrap(),
            seeds: vec![],
            max_payload: 1024,
        });
        let client = broker.clients.get_mut(&7).unwrap();
        client.opts.protocol = protocol;
        client.connected = false;
        broker.broadcast_discovery();
        assert!(frames.is_empty());
        broker.clients.get_mut(&7).unwrap().connected = true;
        broker.broadcast_discovery();
        assert!(frames.is_empty(), "discovery preceded the first PONG");
        assert!(broker.handle(7, WireCommand::Ping));
        assert_eq!(frames.try_recv().unwrap().as_ref(), b"PONG\r\n");
        broker.broadcast_discovery();
        if protocol == 1 {
            for connect in [true, false] {
                let line = frames.try_recv().unwrap();
                let info: Value =
                    serde_json::from_slice(line.strip_prefix(b"INFO ").unwrap()).unwrap();
                assert_eq!(info["client_id"], 7);
                assert_eq!(info["server_id"], "A");
                assert_eq!(info["connect_info"].as_bool().unwrap_or(false), connect);
                assert!(info.get("connect_urls").is_none());
            }
        }
        assert!(frames.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn multi_stream_counts_parked_pulls_only_for_the_requested_consumer() {
    let (queue, rx) = mpsc::channel(4);
    let (_applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    for p in [
        pull(),
        request("$JS.API.CONSUMER.INFO.RETURNS.WORK"),
        request("$JS.API.CONSUMER.INFO.ORDERS.WORK"),
    ] {
        assert!(b.handle(7, WireCommand::Pub(p)));
    }
    b.replica.take();
    let handler: Handler = Box::new(|cmd| {
        Box::pin(async move {
            let Command::Consumer { stream, name, op } = cmd else {
                panic!()
            };
            if matches!(op, nats_rust_jetstream::replica::ConsumerOp::Pull) {
                return empty();
            }
            IngressReply::Handled(Ok(json!({"stream_name":stream, "name":name})))
        })
    });
    serve(rx, handler, true, Arc::new(std::sync::Mutex::new(b))).await;
    for (stream, count) in [("RETURNS", 0), ("ORDERS", 1)] {
        let frame = replies.try_recv().unwrap();
        let (_, body) = std::str::from_utf8(&frame)
            .unwrap()
            .split_once("\r\n")
            .unwrap();
        let info: Value = serde_json::from_str(body).unwrap();
        assert_eq!(info["stream_name"], stream);
        assert_eq!(info["num_waiting"], count, "{stream}.WORK");
    }
}

#[test]
fn multi_stream_delete_requires_an_enrolled_catalog_and_an_empty_request() {
    let (queue, mut requests) = mpsc::channel(3);
    let (_applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    let mut p = request("$JS.API.STREAM.DELETE.ORDERS");
    p.payload = Bytes::from_static(br#"{"other":true}"#);
    assert!(b.handle(7, WireCommand::Pub(p.clone())));
    error(&mut replies);
    assert!(requests.try_recv().is_err());
    for payload in [Bytes::new(), Bytes::from_static(b"{}")] {
        p.payload = payload;
        assert!(b.handle(7, WireCommand::Pub(p.clone())));
        let item = requests.try_recv().expect("DELETE must enter Raft");
        assert_eq!(item.kind, Some("stream_delete"));
        assert_eq!(
            serde_json::to_value(item.command).unwrap(),
            json!({"Delete":{"name":"ORDERS"}})
        );
    }
    assert!(replies.try_recv().is_err());
    let (queue, mut fixed) = mpsc::channel(1);
    let (mut b, _replies) = broker(Ingress::Fixed {
        queue,
        catalog: false,
    });
    assert!(!enqueue(&mut b, 7, DEFAULT_ACCOUNT, &p, false));
    assert!(fixed.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn multi_stream_wake_rechecks_the_original_consumer_before_delivery() {
    let (queue, rx) = mpsc::channel(2);
    let (applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert!(b.handle(7, WireCommand::Pub(pull())));
    b.replica.take();
    let first = std::sync::atomic::AtomicBool::new(true);
    let handler: Handler = Box::new(move |cmd| {
        let request = serde_json::to_value(cmd).unwrap();
        assert_eq!(request["Consumer"]["stream"], "ORDERS");
        assert_eq!(request["Consumer"]["name"], "WORK");
        let result = if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
            assert_eq!(request["Consumer"]["op"], "Pull");
            applied.send_modify(|_| {});
            json!({"code":404,"err_code":10037,"created":123})
        } else {
            assert_eq!(
                request["Consumer"]["op"],
                json!({"ResumePull":{"created":123}})
            );
            json!({"code":404,"err_code":10014})
        };
        Box::pin(async { IngressReply::Handled(Err(result)) })
    });
    serve(rx, handler, true, Arc::new(std::sync::Mutex::new(b))).await;
    let reply = replies.try_recv().unwrap();
    assert!(std::str::from_utf8(&reply)
        .unwrap()
        .contains("409 Consumer Deleted"));
    assert!(replies.try_recv().is_err());
}

#[test]
fn dual_consumer_delete_only_admits_empty_enrolled_requests() {
    let (tx, mut rx) = mpsc::channel(2);
    let (_applied, known) = tokio::sync::watch::channel(subjects());
    let (mut b, mut replies) = broker(Ingress::Enrolled {
        queue: tx,
        known,
        advertised: false,
    });
    let mut p = request("$JS.API.CONSUMER.DELETE.ORDERS.WORK");
    for data in [b"null".as_slice(), br#"{"force":true}"#, b"[]"] {
        p.payload = Bytes::copy_from_slice(data);
        assert!(b.handle(7, WireCommand::Pub(p.clone())));
        error(&mut replies);
        assert!(rx.try_recv().is_err());
    }
    for data in [b"".as_slice(), b"{}"] {
        p.payload = Bytes::copy_from_slice(data);
        assert!(b.handle(7, WireCommand::Pub(p.clone())));
        let item = rx.try_recv().expect("consumer delete must enter Raft");
        assert_eq!(item.kind, Some("consumer_delete"));
        assert_eq!(
            serde_json::to_value(item.command).unwrap(),
            json!({"Consumer":{"stream":"ORDERS","name":"WORK","op":"Delete"}})
        );
    }
    assert!(replies.try_recv().is_err());
    let (mut b, mut replies) = broker(Ingress::Waiting);
    assert!(b.handle(7, WireCommand::Pub(p.clone())));
    assert_eq!(
        error(&mut replies)["type"],
        "io.nats.jetstream.api.v1.consumer_delete_response"
    );
    let (queue, mut rx) = mpsc::channel(1);
    let (mut b, _) = broker(Ingress::Fixed {
        queue,
        catalog: true,
    });
    assert!(!enqueue(&mut b, 7, DEFAULT_ACCOUNT, &p, false));
    assert!(rx.try_recv().is_err());
}

#[test]
fn dual_consumer_ack_keeps_the_complete_identity_and_generation() {
    let (_tx, known) = tokio::sync::watch::channel(subjects());
    let subject = "$JS.ACK._.szMpdrwD.ORDERS.AUDIT.1.2.2.80.0.111";
    let mut p = request(subject);
    p.payload = Bytes::from_static(b"+ACK");
    let (cmd, kind, wait) = consumer::parse(&p, &known).expect("accept a bound R3 ACK");
    assert!(kind.is_none() && wait.is_none());
    assert_eq!(
        serde_json::to_value(cmd).unwrap(),
        json!({
            "Consumer":{"stream":"ORDERS","name":"AUDIT","op":{"Ack":{"token":subject}}}
        })
    );
    for bad in [
        subject.replace(".111", ".0"),
        subject.replace(".111", ""),
        subject.replace(".111", ".111.extra"),
        subject.replace(".111", ".a"),
        subject.replace("szMpdrwD", "other"),
        subject.replace("._.", ".D."),
    ] {
        p.subject = bad;
        assert!(consumer::parse(&p, &known).is_none(), "{}", p.subject);
    }
}

#[test]
fn dual_consumer_forwarded_info_cannot_count_a_waiter_from_an_older_creation() {
    use nats_rust_jetstream::replica::ConsumerOp;
    let mut r = Replica::catalog();
    r.apply(123, &Command::Create {
        name: "ORDERS".into(),
        config: json!({"name":"ORDERS","num_replicas":3,"storage":"file","subjects":["events.>"]}),
    }).unwrap();
    let cmd = |op| Command::Consumer {
        stream: "ORDERS".into(),
        name: "WORK".into(),
        op,
    };
    let add = cmd(ConsumerOp::propose_create(
        json!({"durable_name":"WORK","num_replicas":3,"ack_policy":"explicit"}),
    ));
    let original = r.apply(123, &add).unwrap();
    let (queue, mut rx) = mpsc::channel(2);
    let (_applied, known) = tokio::sync::watch::channel(r.catalog_subjects());
    let (mut b, _replies) = broker(Ingress::Enrolled {
        queue,
        advertised: true,
        known,
    });
    assert!(b.handle(7, WireCommand::Pub(pull())));
    let state = Arc::new(std::sync::Mutex::new(b));
    let mut waiting = pulls::Waiters::default();
    let mut item = rx.try_recv().unwrap();
    assert!(waiting.admit(&mut item, &state));
    let empty = r.apply(123, &item.command).unwrap_err();
    let created = empty["created"].as_u64().unwrap();
    waiting.park(item, &empty, created);
    assert_eq!(waiting.count(&state, &original), 1);

    // A forwarded reply from the leader may arrive before local apply
    // notifies this broker's watch about a deletion on another connection.
    r.apply(123, &cmd(ConsumerOp::Delete)).unwrap();
    let fresh = r.apply(123, &add).unwrap();
    assert_ne!(original["created"], fresh["created"]);
    assert_eq!(
        waiting.count(&state, &fresh),
        0,
        "the waiter belongs to the retired consumer"
    );
    assert_eq!(
        waiting.count(&state, &r.apply(123, &cmd(ConsumerOp::Info)).unwrap()),
        0
    );
}
