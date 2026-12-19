// SPDX-License-Identifier: Apache-2.0
//! Linux staged startup. The unauthenticated, strictly local profile and
//! the operator-pinned TLS profile use separate admission and listeners.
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
#[cfg(feature = "local-enrollment")]
use std::{collections::BTreeMap, net::SocketAddr};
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
        stage_core(
            self.cfg,
            id,
            client,
            route,
            #[cfg(feature = "local-enrollment")]
            None,
        )
        .await
    }
}

#[cfg(feature = "local-enrollment")]
impl RoutedReplicaOptions {
    pub fn private_certificate(&self) -> Option<[u8; 32]> {
        self.0
            .private_routes
            .as_ref()
            .map(|profile| profile.tls.identity().1)
    }

    /// Consume a preflighted private configuration and the two descriptors
    /// already bound to this member. No enrollment runs on the route socket.
    pub async fn start_private_core(
        self,
        id: String,
        listeners: RoutedListeners,
        pins: BTreeMap<SocketAddr, [u8; 32]>,
    ) -> Result<(Server, StagedRoutes), Error> {
        self.start_private_core_with_clients(id, listeners, pins, BTreeMap::new())
            .await
    }

    /// When discovery is explicitly enabled, require the client endpoints
    /// from the same preflighted deployment as the TLS pins.
    pub async fn start_private_core_with_clients(
        self,
        id: String,
        listeners: RoutedListeners,
        pins: BTreeMap<SocketAddr, [u8; 32]>,
        clients: BTreeMap<SocketAddr, SocketAddr>,
    ) -> Result<(Server, StagedRoutes), Error> {
        let RoutedListeners { client, route } = listeners;
        if client.local_addr()? != self.client_addr()
            || route.local_addr()? != self.cluster().listen
            || nkeys::KeyPair::from_public_key(&id)?.key_pair_type() != nkeys::KeyPairType::Server
        {
            return Err("private identity or listener mismatch".into());
        }
        let profile = self
            .0
            .private_routes
            .as_ref()
            .ok_or("private TLS credentials required")?;
        let transport =
            nats_rust_routes::PrivateRoutes::new(profile.tls.clone(), self.cluster().listen, pins)?;
        let transport = if profile.discover_clients {
            transport.with_client_endpoints(self.client_addr(), clients)?
        } else {
            transport
        };
        stage_core(self.0, id, client, route, Some(transport)).await
    }
}

async fn stage_core(
    cfg: Config,
    id: String,
    client: std::net::TcpListener,
    route: std::net::TcpListener,
    #[cfg(feature = "local-enrollment")] private: Option<nats_rust_routes::PrivateRoutes>,
) -> Result<(Server, StagedRoutes), Error> {
    let (send, handoff) = oneshot::channel();
    let stage = Staging {
        id,
        client,
        handoff,
    };
    let server = Server::start_inner(Options(cfg), Some(Setup::Staged(stage))).await?;
    Ok((
        server,
        StagedRoutes {
            listener: route,
            #[cfg(feature = "local-enrollment")]
            private,
            send,
        },
    ))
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
    #[cfg(feature = "local-enrollment")]
    private: Option<nats_rust_routes::PrivateRoutes>,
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
                #[cfg(feature = "local-enrollment")]
                private: self.private,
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
