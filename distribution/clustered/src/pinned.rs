// SPDX-License-Identifier: Apache-2.0
//! Both Linux entry points use the identical fixed-credential admission path.
use nats_openraft_apply::native::Plan;
use nats_server_rust::{CliReplica, Error, RoutedReplicaOptions, Server};
use std::future::Future;

pub(super) fn prepare(
    options: RoutedReplicaOptions,
) -> Result<impl Future<Output = Result<CliReplica, Error>>, Error> {
    let plan = Plan::inspect(
        options
            .config_path()
            .ok_or("replicated JetStream requires -c")?,
        options.server_name(),
        options.client_addr(),
        options.store_dir(),
        options.cluster(),
    )?;
    Ok(async move {
        let (prepared, pins) = plan.open().await?;
        // Plan::inspect requires both pinned locators on every member.
        let options = options.with_full_mesh(&pins)?;
        let client = prepared.client();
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
        Ok(CliReplica::new(server, stop, task))
    })
}
