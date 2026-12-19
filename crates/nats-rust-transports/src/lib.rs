//! NATS transport adapters. The broker supplies INFO and processes the same
//! byte stream for TCP, TLS, WS and WSS. No protocol commands are parsed here.
#![forbid(unsafe_code)]

use std::io;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};

pub mod mqtt;
mod tls;
#[cfg(feature = "private-routes")]
pub use tls::PeerTls;
mod websocket;
pub use tls::{Tls, TlsConfig, TlsOptions};
pub use websocket::WsConfig;

pub trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
pub type BoxIo = Box<dyn Io>;

fn invalid(message: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.to_string())
}

async fn deadline<T>(
    duration: Duration,
    message: &'static str,
    handshake: impl std::future::Future<Output = io::Result<T>>,
) -> io::Result<T> {
    tokio::time::timeout(duration, handshake)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, message))?
}
