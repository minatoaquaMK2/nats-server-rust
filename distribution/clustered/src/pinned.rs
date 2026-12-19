// SPDX-License-Identifier: Apache-2.0
//! Both Linux entry points use the identical fixed-credential admission path.
use nats_openraft_apply::native::Plan;
use nats_server_rust::{CliReplica, Error, RoutedReplicaOptions, Server};
use std::future::Future;

pub(super) fn prepare(options: RoutedReplicaOptions) -> Result<Launch, Error> {
    let path = options
        .config_path()
        .ok_or("replicated JetStream requires -c")?;
    #[cfg(all(feature = "local-enrollment", target_os = "linux"))]
    if let Some(pin) = options.private_certificate() {
        let plan = nats_openraft_apply::native::PrivatePlan::inspect(
            path,
            options.server_name(),
            options.client_addr(),
            options.store_dir(),
            options.cluster(),
            pin,
        )?;
        return Ok(Box::pin(private(options, plan)));
    }
    let plan = Plan::inspect(
        path,
        options.server_name(),
        options.client_addr(),
        options.store_dir(),
        options.cluster(),
    )?;
    Ok(Box::pin(async move {
        let (prepared, pins) = plan.open().await?;
        // Plan::inspect requires both pinned locators on every member.
        let options = options.with_full_mesh(&pins)?;
        let client = prepared.client();
        let shutdown = client.clone();
        let (server, channel) = Server::start_routed_catalog_replica(options, pins, move |op| {
            let client = client.clone();
            async move { client.submit(op).await }
        })
        .await?;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = match prepared.start(channel, stopped).await {
            Ok(task) => task,
            Err(error) => {
                server.shutdown().await?;
                return Err(error);
            }
        };
        Ok(CliReplica::new(server, stop, task)
            .with_leader_transfer(async move { shutdown.transfer_on_shutdown().await }))
    }))
}

type Launch = std::pin::Pin<Box<dyn Future<Output = Result<CliReplica, Error>>>>;

#[cfg(all(feature = "local-enrollment", target_os = "linux"))]
async fn private(
    options: RoutedReplicaOptions,
    plan: nats_openraft_apply::native::PrivatePlan,
) -> Result<CliReplica, Error> {
    use nats_server_rust::RoutedListeners;
    use tokio::{
        net::TcpListener,
        sync::{oneshot, watch},
        time::{timeout, Duration},
    };

    // A busy address must not consume a fresh authorization. Only the
    // descriptors are reserved here. No peer contact until after replay.
    let listeners = RoutedListeners {
        client: TcpListener::bind(options.client_addr()).await?.into_std()?,
        route: TcpListener::bind(options.cluster().listen)
            .await?
            .into_std()?,
    };
    let certs = plan.certificates();
    let clients = plan.client_endpoints();
    let (prepared, pins) = timeout(Duration::from_secs(8), plan.open()).await??;
    let (server, routes) = options
        .start_private_core_with_clients(pins.own.public_key(), listeners, certs, clients)
        .await?;
    let (stop, stopped) = oneshot::channel();
    let (quorum, observed) = watch::channel(false);
    let probe = prepared.client();
    let shutdown = probe.clone();
    let start = async move {
        let client = prepared.client();
        let subjects = client.known_subjects().await;
        let channel = routes
            .attach(
                pins.into(),
                observed,
                move |op| {
                    let client = client.clone();
                    async move { client.submit_local(op).await }
                },
                subjects,
            )
            .await?;
        prepared.start(channel, stopped).await
    };
    let result = timeout(Duration::from_secs(5), start)
        .await
        .map_err(Error::from)
        .and_then(std::convert::identity);
    let running = match result {
        Ok(task) => task,
        Err(err) => {
            server.shutdown().await?;
            return Err(err);
        }
    };
    let task = tokio::spawn(async move {
        tokio::select! {
            result = running => result?,
            _ = super::local::monitor(probe, quorum) => Err("quorum monitor stopped".into()),
        }
    });
    Ok(CliReplica::new(server, stop, task)
        .with_leader_transfer(async move { shutdown.transfer_on_shutdown().await }))
}
