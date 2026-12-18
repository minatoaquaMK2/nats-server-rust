//! The ordinary Linux CLI statically links the local three-voter backend.
//! Embedders continue to use nats_server_rust::Server.
#![forbid(unsafe_code)]

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
#[path = "../distribution/clustered/src/local.rs"]
mod local;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
#[path = "../distribution/clustered/src/pinned.rs"]
mod pinned;

#[tokio::main]
async fn main() {
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    let run = nats_server_rust::run_cli_with_local_replica(pinned::prepare, |options| {
        local::prepare(
            options,
            std::env::var_os("NATS_R3_LOCAL_OWNER").map(Into::into),
        )
    });
    #[cfg(not(all(target_os = "linux", feature = "local-enrollment")))]
    let run = nats_server_rust::run_cli();

    if let Err(e) = run.await {
        eprintln!("nats-server: {e}");
        std::process::exit(1)
    }
}
