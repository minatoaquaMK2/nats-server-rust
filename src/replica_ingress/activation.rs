// SPDX-License-Identifier: Apache-2.0
//! The broker owns the receive loop, subscription state and task lifetime.
//! The host supplies a single controlled route handoff and live admission.
use super::{serve, Handler, Ingress, KnownSubjects};
use crate::Shared;
use nats_rust_routes::{
    ControlChannel, ControlPins, ControlSigner, Publication, Routes, ServerConfig,
};
use std::{io, net::TcpListener};
use tokio::sync::{mpsc, oneshot, watch};

pub(crate) struct Handoff {
    pub listener: TcpListener,
    pub pins: ControlPins<dyn ControlSigner>,
    pub quorum: watch::Receiver<bool>,
    pub ready: oneshot::Sender<io::Result<ControlChannel>>,
    pub handler: Handler,
    pub known: KnownSubjects,
}

// A late reciprocal dial can replace an authenticated connection and
// invalidate in-flight RPCs bound to its generation. Use the route layer's
// duplicate suppression order only after checking the full locator set.
// Never remove a bad seed before the control plane can reject it.
pub(super) fn select_dialers<S: ControlSigner + ?Sized>(
    cluster: &mut ServerConfig,
    pins: &ControlPins<S>,
) -> io::Result<()> {
    let own = pins.own.public_key();
    let [a, b] = cluster.seeds.as_slice() else {
        return Err(io::Error::other("full mesh requires two routes"));
    };
    if a == b
        || cluster.seeds.iter().any(|addr| {
            !pins
                .members
                .iter()
                .any(|m| m.listen == *addr && m.server_id != own)
        })
    {
        return Err(io::Error::other("routes differ from authenticated roster"));
    }
    cluster.seeds.retain(|addr| {
        pins.members
            .iter()
            .any(|m| m.listen == *addr && own < m.server_id)
    });
    Ok(())
}

pub(crate) async fn attach(
    request: oneshot::Receiver<Handoff>,
    inbound: mpsc::UnboundedSender<Publication>,
    state: Shared,
) {
    let Ok(Handoff {
        listener,
        pins,
        mut quorum,
        ready,
        handler,
        known,
    }) = request.await
    else {
        return;
    };
    let (mut cluster, reporter) = {
        let b = state.lock().unwrap();
        let mut cluster = b.cfg.cluster.clone().expect("validated local cluster");
        cluster.server_id = b.id.clone();
        cluster.server_name = b.name.clone();
        (cluster, b.dial_reporter.clone())
    };
    if let Err(e) = select_dialers(&mut cluster, &pins) {
        let _ = ready.send(Err(e));
        return;
    }
    let channel =
        match Routes::start_controlled_prebound(cluster, inbound, pins, Some(reporter), listener)
            .await
        {
            Ok(channel) => channel,
            Err(e) => {
                let _ = ready.send(Err(e));
                return;
            }
        };
    let (queue, rx) = mpsc::channel(32);
    {
        // SUB, UNSUB and disconnect all share this lock. Existing and new
        // interest must appear exactly once, with the original queue counts.
        let mut b = state.lock().unwrap();
        for client in b.clients.values() {
            for sub in client.subs.values() {
                channel.routes.subscribe(
                    &client.identity.account,
                    &sub.pattern,
                    sub.queue.as_deref(),
                );
            }
        }
        b.routes = Some(channel.routes.clone());
        b.replica = Some(Ingress::Enrolled {
            queue,
            advertised: false,
            known,
        });
    }
    if ready.send(Ok(channel)).is_err() {
        let mut b = state.lock().unwrap();
        b.replica = Some(Ingress::Waiting);
        if let Some(routes) = b.routes.take() {
            routes.shutdown();
        }
        return;
    }
    // Readiness notifications only control INFO. Each operation goes to
    // the actual Raft barrier, including the first request to a new leader.
    let publish_info = async {
        loop {
            let available = *quorum.borrow_and_update();
            {
                let mut b = state.lock().unwrap();
                let Some(Ingress::Enrolled { advertised, .. }) = &mut b.replica else {
                    return;
                };
                if *advertised != available {
                    *advertised = available;
                    b.broadcast_discovery();
                }
            }
            if quorum.changed().await.is_err() {
                break;
            }
        }
    };
    tokio::select! {
        _ = publish_info => {},
        _ = serve(rx, handler, true, state.clone()) => {},
    }
    state.lock().unwrap().replica = Some(Ingress::Waiting);
}
