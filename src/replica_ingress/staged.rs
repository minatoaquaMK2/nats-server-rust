// SPDX-License-Identifier: Apache-2.0
//! Linux deployment hook. No ordinary Options or pinned credentials
//! can be converted into this unauthenticated, strictly local profile.
use super::{activation::Handoff, RoutedListeners, RoutedReplicaOptions, Setup, Staging};
use crate::{
    config::{
        local_candidate::{inspect_effective, Candidate},
        Config,
    },
    run_replica_cli, storage_guard, CliReplica, Error, Options, Server,
};
use nats_rust_jetstream::replica::{CatalogSubjects, Command, IngressReply};
use nats_rust_routes::{ControlChannel, ControlPins, ControlSigner};
use std::{future::Future, net::SocketAddrV4, path::Path};
use tokio::sync::{oneshot, watch};

#[cfg(test)]
mod tests;

pub struct LocalReplicaOptions {
    cfg: Config,
    client: SocketAddrV4,
    route: SocketAddrV4,
    peers: [SocketAddrV4; 2],
}

impl LocalReplicaOptions {
    pub fn client_addr(&self) -> SocketAddrV4 {
        self.client
    }

    pub fn route_addr(&self) -> SocketAddrV4 {
        self.route
    }

    pub fn peers(&self) -> [SocketAddrV4; 2] {
        self.peers
    }

    pub fn cluster_name(&self) -> &str {
        &self
            .cfg
            .cluster
            .as_ref()
            .expect("validated cluster")
            .cluster_name
    }

    pub fn server_name(&self) -> &str {
        self.cfg.name.as_deref().expect("validated name")
    }

    pub fn store_dir(&self) -> &Path {
        &self.cfg.store_dir
    }

    /// The listener serving NATS never changes. The host retains the original
    /// route descriptor for mutually authenticated enrollment.
    pub async fn start_core(
        self,
        id: String,
        listeners: RoutedListeners,
    ) -> Result<(Server, StagedRoutes), Error> {
        let RoutedListeners { client, route } = listeners;
        if client.local_addr()? != self.client.into()
            || route.local_addr()? != self.route.into()
            || nkeys::KeyPair::from_public_key(&id)?.key_pair_type() != nkeys::KeyPairType::Server
        {
            return Err("staged identity or listener mismatch".into());
        }
        let (send, handoff) = oneshot::channel();
        let stage = Staging {
            id,
            client,
            handoff,
        };
        let server = Server::start_inner(Options(self.cfg), Some(Setup::Staged(stage))).await?;
        Ok((
            server,
            StagedRoutes {
                listener: route,
                send,
            },
        ))
    }
}

/// Classification uses the same effective config and ordered argv as -t.
/// Never try local after a failed deployment pin check.
pub async fn run_cli_with_local_replica<P, PF, L, LF>(pinned: P, local: L) -> Result<(), Error>
where
    P: FnOnce(RoutedReplicaOptions) -> Result<PF, Error>,
    L: FnOnce(LocalReplicaOptions) -> Result<LF, Error>,
    PF: Future<Output = Result<CliReplica, Error>>,
    LF: Future<Output = Result<CliReplica, Error>>,
{
    enum Launch<P, L> {
        Pinned(P),
        Local(L),
    }
    run_replica_cli(|cfg, cli| {
        let profile = inspect_effective(cfg, cli, &std::env::current_dir()?)?;
        let launch = match profile {
            Candidate::NeedsPinnedInspection => {
                storage_guard::validate_replica(&cfg.store_dir)?;
                Launch::Pinned(pinned(RoutedReplicaOptions::checked(cfg.clone()))?)
            }
            Candidate::Local {
                store,
                client,
                route,
                peers,
            } => {
                cfg.store_dir = store;
                // Inspect the owner and no-follow directory chain before
                // the common storage guard traverses a configured path.
                let start = local(LocalReplicaOptions {
                    cfg: cfg.clone(),
                    client,
                    route,
                    peers,
                })?;
                storage_guard::validate_replica(&cfg.store_dir)?;
                Launch::Local(start)
            }
        };
        Ok(async move {
            match launch {
                Launch::Pinned(start) => start.await,
                Launch::Local(start) => start.await,
            }
        })
    })
    .await
}

/// Sole ownership of the original route socket. Enrollment borrows it.
/// Moving this handle into attach ends enrollment before route accepts begin.
pub struct StagedRoutes {
    listener: std::net::TcpListener,
    send: oneshot::Sender<Handoff>,
}

impl StagedRoutes {
    pub fn listener(&self) -> &std::net::TcpListener {
        &self.listener
    }

    /// The applied subjects only decide whether to send an error after a
    /// failed barrier or a full queue. They never admit commands or reads.
    pub async fn attach<F, Fut>(
        self,
        pins: ControlPins<dyn ControlSigner>,
        quorum: watch::Receiver<bool>,
        handler: F,
        known: watch::Receiver<CatalogSubjects>,
    ) -> Result<ControlChannel, Error>
    where
        F: Fn(Command) -> Fut + Send + 'static,
        Fut: Future<Output = IngressReply> + Send + 'static,
    {
        let (ready, channel) = oneshot::channel();
        self.send
            .send(Handoff {
                listener: self.listener,
                pins,
                quorum,
                ready,
                handler: Box::new(move |command| Box::pin(handler(command))),
                known,
            })
            .map_err(|_| "Core stopped before route activation")?;
        Ok(channel.await??)
    }
}
