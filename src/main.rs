//! Standalone entry point. Embedders use nats_server_rust::Server.
#[tokio::main]
async fn main() {
    if let Err(e) = nats_server_rust::run_cli().await {
        eprintln!("nats-server: {e}");
        std::process::exit(1)
    }
}
