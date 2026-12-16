use bytes::Bytes;
use nats_rust_routes::{Publication, Routes, ServerConfig};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};

pub type Inbox = mpsc::UnboundedReceiver<Publication>;

pub fn config(letter: char) -> ServerConfig {
    ServerConfig {
        server_id: format!("N{}{}", letter, "A".repeat(54)),
        server_name: format!("RUST_{letter}"),
        cluster_name: "TESTCLUSTER".into(),
        listen: "127.0.0.1:0".parse().unwrap(),
        seeds: Vec::<SocketAddr>::new(),
        max_payload: 1024 * 1024,
    }
}

pub async fn node(config: ServerConfig) -> (Routes, Inbox) {
    let (tx, rx) = mpsc::unbounded_channel();
    (Routes::start(config, tx).await.unwrap(), rx)
}

pub fn publication(subject: &str) -> Publication {
    Publication {
        subject: subject.into(),
        payload: Bytes::from_static(b"abc\r\n\0\x81"),
        ..Publication::default()
    }
}

pub async fn until(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(6), async {
        while !condition() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("route state did not converge");
}

pub async fn next(inbox: &mut Inbox) -> Publication {
    timeout(Duration::from_secs(3), inbox.recv())
        .await
        .expect("message timeout")
        .expect("broker closed")
}
