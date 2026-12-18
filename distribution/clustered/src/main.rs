// SPDX-License-Identifier: Apache-2.0
//! Static composition only. The broker owns argument parsing and all process
//! handling. No second NATS runtime, child process, or fixture entry point.
#![forbid(unsafe_code)]
use nats_server_rust::{run_cli_with_replica, Error};

#[cfg(all(feature = "local-enrollment", target_os = "linux"))]
mod local;
mod pinned;

async fn run() -> Result<(), Error> {
    #[cfg(all(feature = "local-enrollment", target_os = "linux"))]
    if let Some(root) = std::env::var_os("NATS_R3_LOCAL_OWNER") {
        return nats_server_rust::run_cli_with_local_replica(pinned::prepare, |options| {
            local::prepare(options, Some(root.into()))
        })
        .await;
    }
    run_cli_with_replica(pinned::prepare).await
}

#[tokio::main(worker_threads = 2)]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("nats-server: {error}");
        std::process::exit(1);
    }
}
