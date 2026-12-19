// SPDX-License-Identifier: Apache-2.0
// Included under replica_ingress::admission_tests in a disposable source copy.
// Poll the real worker without a network, timers or scheduling assumptions.
#[tokio::test]
async fn info_serialization_and_failure_boundary() {
    use nats_rust_jetstream::replica::ConsumerOp;
    use std::task::{Context, Poll, Waker};
    use tokio::sync::oneshot;

    let (tx, rx) = mpsc::channel(8);
    let (entered, mut calls) = mpsc::unbounded_channel();
    let handler: Handler = Box::new(move |command| {
        let (release, done) = oneshot::channel();
        entered.send((command, release)).unwrap();
        Box::pin(async move { done.await.unwrap() })
    });
    let state = Arc::new(std::sync::Mutex::new(
        Broker::new(Config::default(), "A".into()).unwrap(),
    ));
    let mut worker = Box::pin(serve(rx, handler, true, state));
    let mut poll = || {
        worker
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    };
    let send = |command| {
        assert!(tx
            .try_send(Item {
                command,
                kind: None,
                target: None,
                unhandled_subject: None,
                wait: None,
                report_unavailable: false
            })
            .is_ok());
    };
    let stream = || Command::Info {
        name: "OBSERVE".into(),
    };
    let consumer = || Command::Consumer {
        stream: "OBSERVE".into(),
        name: "WORK".into(),
        op: ConsumerOp::Info,
    };

    send(stream());
    send(consumer());
    assert!(matches!(poll(), Poll::Pending));
    let (op, first) = calls.try_recv().unwrap();
    assert!(matches!(op, Command::Info { .. }));
    assert!(calls.try_recv().is_err());
    assert_eq!(tx.capacity(), 7, "second read must still be queued");
    first
        .send(IngressReply::Handled(Ok(json!({}))))
        .ok()
        .unwrap();
    assert!(matches!(poll(), Poll::Pending));
    let (op, second) = calls.try_recv().unwrap();
    assert!(matches!(
        op,
        Command::Consumer {
            op: ConsumerOp::Info,
            ..
        }
    ));

    // This INFO and mutation were already queued at failure. Neither may be
    // proposed when the next quorum becomes available.
    send(stream());
    send(Command::Delete {
        name: "OBSERVE".into(),
    });
    second.send(IngressReply::Unresolved).ok().unwrap();
    assert!(matches!(poll(), Poll::Pending));
    assert_eq!(tx.capacity(), 8);
    assert!(calls.try_recv().is_err());

    // A later invocation gets its own decision.
    send(consumer());
    assert!(matches!(poll(), Poll::Pending));
    let (op, fresh) = calls.try_recv().unwrap();
    assert!(matches!(
        op,
        Command::Consumer {
            op: ConsumerOp::Info,
            ..
        }
    ));
    fresh
        .send(IngressReply::Handled(Ok(json!({}))))
        .ok()
        .unwrap();
    drop(tx);
    assert!(matches!(poll(), Poll::Ready(())));
    assert!(calls.try_recv().is_err());
}
