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
