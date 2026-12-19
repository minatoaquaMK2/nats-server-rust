// SPDX-License-Identifier: Apache-2.0
//! Linux-only owner-local startup. No implicit enrollment on a
//! failed pin check, no second client listener and no standalone storage.
use nats_local_owner_catalog::{
    broker::{Lease, Plan},
    Scope,
};
use nats_openraft_apply::native::{inspect_local, open_local, Client};
use nats_server_rust::{CliReplica, Error, LocalReplicaOptions, RoutedListeners, StagedRoutes};
use std::{
    future::Future,
    io,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::{oneshot, watch},
    task, time,
};

const ACTIVATION_TIMEOUT: Duration = Duration::from_secs(5);

// Dropping a Tokio JoinHandle does not cancel spawn_blocking. Signal even
// when the owning async task is cancelled during startup or on an error.
#[derive(Default)]
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn retry_busy<T>(mut f: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    let until = Instant::now() + Duration::from_millis(500);
    loop {
        match f() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(5))
            }
            other => return other,
        }
    }
}

pub(super) fn prepare(
    options: LocalReplicaOptions,
    root: Option<PathBuf>,
) -> Result<impl Future<Output = Result<CliReplica, Error>>, Error> {
    let route = options.route_addr();
    let [a, b] = options.peers();
    let scope = Scope::new(options.cluster_name(), [route, a, b])?;
    let name = options.server_name();
    let store = options.store_dir();
    let plan = retry_busy(|| match &root {
        Some(root) => Plan::inspect(root, scope.clone(), name, route, store),
        None => {
            let home = std::env::var_os("HOME")
                .map(PathBuf::from)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing owner home"))?;
            Plan::inspect_default(&home, scope.clone(), name, route, store)
        }
    })?;
    inspect_local(&plan)?;
    Ok(async move {
        let listeners = RoutedListeners {
            client: tokio::net::TcpListener::bind(options.client_addr())
                .await?
                .into_std()?,
            route: tokio::net::TcpListener::bind(route).await?.into_std()?,
        };
        let cancel = CancelOnDrop::default();
        let flag = cancel.0.clone();
        let claim = task::spawn_blocking(move || {
            retry_busy(|| {
                if flag.load(Ordering::Acquire) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                plan.claim()
            })
        });
        let lease = time::timeout(ACTIVATION_TIMEOUT, claim).await???;
        let (server, routes) = options
            .start_core(lease.identity().public_key().into(), listeners)
            .await?;
        let (stop, stopped) = oneshot::channel();
        let (ready, mut running) = oneshot::channel::<Client>();
        let done = tokio::spawn(serve(lease, routes, cancel, stopped, ready));
        Ok(
            CliReplica::new(server, stop, done).with_leader_transfer(async move {
                // SIGTERM during enrollment must never wait for another peer.
                let Ok(client) = running.try_recv() else {
                    return Ok(None);
                };
                client.transfer_on_shutdown().await
            }),
        )
    })
}

async fn serve(
    lease: Lease,
    routes: StagedRoutes,
    cancel: CancelOnDrop,
    mut stopped: oneshot::Receiver<()>,
    ready: oneshot::Sender<Client>,
) -> Result<(), Error> {
    let flag = cancel.0.clone();
    let mut worker = task::spawn_blocking(move || {
        let result = lease.await_activation(routes.listener(), &flag)?;
        Ok::<_, io::Error>((result, routes))
    });
    let (activation, routes) = tokio::select! {
        biased;
        _ = &mut stopped => {
            drop(cancel);
            worker.await??;
            return Ok(());
        }
        result = &mut worker => result??,
    };
    let activation = activation.ok_or("enrollment ended before activation")?;
    let (quorum, observed) = watch::channel(false);
    let launch = async move {
        let (prepared, pins) = open_local(activation).await?;
        let client = prepared.client();
        let subjects = client.known_subjects().await;
        let channel = routes
            .attach(
                pins,
                observed,
                move |op| {
                    let client = client.clone();
                    async move { client.submit_local(op).await }
                },
                subjects,
            )
            .await?;
        Ok::<_, Error>((prepared, channel))
    };
    let (prepared, channel) = tokio::select! {
        biased;
        _ = &mut stopped => return Ok(()),
        result = time::timeout(ACTIVATION_TIMEOUT, launch) => result??,
    };
    let probe = prepared.client();
    let running = time::timeout(ACTIVATION_TIMEOUT, prepared.start(channel, stopped)).await??;
    let _ = ready.send(probe.clone());
    tokio::select! {
        result = running => result?,
        _ = monitor(probe, quorum) => Err("quorum monitoring stopped".into()),
    }
}

// INFO is a hint. A previous success never admits a later operation.
pub(super) async fn monitor(probe: Client, quorum: watch::Sender<bool>) {
    let mut interval = time::interval(Duration::from_millis(250));
    interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        let current = probe.confirm_quorum().await;
        quorum.send_if_modified(|last| {
            let changed = current != *last;
            *last = current;
            changed
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn aborting_startup_signals_the_blocking_worker() {
        let cancel = CancelOnDrop::default();
        let flag = cancel.0.clone();
        let (entered, waiting) = oneshot::channel();
        let owner = tokio::spawn(async move {
            let _guard = cancel;
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        waiting.await.unwrap();
        assert!(!flag.load(Ordering::Acquire));
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());
        assert!(flag.load(Ordering::Acquire));
    }

    #[test]
    fn only_transient_lock_contention_is_retried() {
        for failure in [
            io::ErrorKind::Interrupted,
            io::ErrorKind::InvalidData,
            io::ErrorKind::PermissionDenied,
        ] {
            let mut attempts = 0;
            let result: io::Result<()> = retry_busy(|| {
                attempts += 1;
                Err(failure.into())
            });
            assert_eq!(result.unwrap_err().kind(), failure);
            assert_eq!(attempts, 1);
        }
        let mut attempts = 0;
        let value = retry_busy(|| {
            attempts += 1;
            if attempts == 1 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            Ok(42)
        });
        assert_eq!(value.unwrap(), 42);
        assert_eq!(attempts, 2);
    }
}
