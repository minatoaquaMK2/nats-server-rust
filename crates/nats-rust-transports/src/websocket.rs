use super::{deadline, invalid, BoxIo, Tls};
use futures_util::{Sink, Stream};
use std::io;
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::{
    handshake::server::{ErrorResponse, Request, Response},
    http::{header, uri::Authority, StatusCode, Uri},
    protocol::WebSocketConfig,
    Bytes, Error, Message,
};
use tokio_tungstenite::{accept_hdr_async_with_config, WebSocketStream};

#[derive(Clone, Debug)]
pub struct WsConfig {
    pub tls: Option<Tls>,
    /// Must be explicitly set to permit a non-TLS listener.
    pub no_tls: bool,
    pub same_origin: bool,
    pub allowed_origins: Vec<String>,
    /// Bound a complete inbound WebSocket message, including continuation
    /// frames. This is distinct from the broker's maximum PUB payload.
    pub max_message_size: usize,
    pub timeout: Duration,
}

#[derive(Debug, PartialEq, Eq)]
struct Origin {
    secure: bool,
    host: String,
    port: u16,
}

impl Origin {
    fn parse(value: &str) -> io::Result<Self> {
        let uri = value.parse::<Uri>().map_err(invalid)?;
        let secure = match uri.scheme_str() {
            Some("http") => false,
            Some("https") => true,
            _ => return Err(invalid("WebSocket origin requires an HTTP or HTTPS scheme")),
        };
        Self::from_authority(
            secure,
            uri.authority()
                .ok_or_else(|| invalid("missing origin host"))?,
        )
    }

    fn from_authority(secure: bool, addr: &Authority) -> io::Result<Self> {
        let host = addr.host();
        if host.is_empty() || addr.as_str().contains('@') {
            return Err(invalid("invalid WebSocket origin host"));
        }
        let port = match addr.port_u16() {
            Some(port) => port,
            None if addr.as_str() == host => {
                if secure {
                    443
                } else {
                    80
                }
            }
            _ => return Err(invalid("invalid WebSocket origin port")),
        };
        Ok(Self {
            secure,
            host: host.to_ascii_lowercase(),
            port,
        })
    }
}

struct Policy {
    secure: bool,
    same: bool,
    allowed: Vec<Origin>,
}

impl Policy {
    fn check(&self, req: &Request) -> Result<(), StatusCode> {
        // Do not accidentally expose the NATS client protocol on a reserved
        // protocol endpoint until the broker supplies a dedicated handler.
        let path = req.uri().path();
        if path.ends_with("/mqtt") || path.ends_with("/leafnode") {
            return Err(StatusCode::NOT_FOUND);
        }
        let headers = req.headers();
        let host = headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .filter(|h| !h.is_empty())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let key = headers
            .get(header::SEC_WEBSOCKET_KEY)
            .ok_or(StatusCode::BAD_REQUEST)?;
        if !matches!(data_encoding::BASE64.decode(key.as_bytes()), Ok(k) if k.len() == 16) {
            return Err(StatusCode::BAD_REQUEST);
        }
        if !self.same && self.allowed.is_empty() {
            return Ok(());
        }
        let origin = headers
            .get(header::ORIGIN)
            .filter(|h| !h.is_empty())
            .or_else(|| headers.get("sec-websocket-origin"))
            .filter(|h| !h.is_empty());
        // Dedicated, non-browser clients can omit Origin under RFC 6455 §1.6.
        let Some(origin) = origin else {
            return Ok(());
        };
        let origin = Origin::parse(origin.to_str().map_err(|_| StatusCode::FORBIDDEN)?)
            .map_err(|_| StatusCode::FORBIDDEN)?;
        if self.same {
            let host = host
                .parse::<Authority>()
                .map_err(|_| StatusCode::BAD_REQUEST)?;
            let expected =
                Origin::from_authority(self.secure, &host).map_err(|_| StatusCode::BAD_REQUEST)?;
            if expected != origin {
                return Err(StatusCode::FORBIDDEN);
            }
        }
        if !self.allowed.is_empty() && !self.allowed.contains(&origin) {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(())
    }
}

impl WsConfig {
    fn policy(&self) -> io::Result<Policy> {
        if self.tls.is_none() && !self.no_tls {
            return Err(invalid("websocket requires TLS configuration"));
        }
        if self.max_message_size == 0 || self.timeout.is_zero() {
            return Err(invalid(
                "WebSocket message limit and timeout must be positive",
            ));
        }
        Ok(Policy {
            secure: self.tls.is_some(),
            same: self.same_origin,
            allowed: self
                .allowed_origins
                .iter()
                .map(|o| Origin::parse(o))
                .collect::<io::Result<_>>()?,
        })
    }

    pub fn validate(&self) -> io::Result<()> {
        self.policy().map(|_| ())
    }

    /// Accept WS or WSS, leaving INFO to the broker *after* HTTP upgrade.
    pub async fn accept(&self, stream: TcpStream) -> io::Result<BoxIo> {
        let policy = self.policy()?;
        deadline(self.timeout, "WebSocket handshake timed out", async {
            let conn: BoxIo = match &self.tls {
                Some(tls) => tls.wrap(stream).await?,
                None => Box::new(stream),
            };
            let config = WebSocketConfig::default()
                .read_buffer_size(16 * 1024)
                .write_buffer_size(0)
                .max_write_buffer_size(4 * FRAME_CHUNK)
                .max_frame_size(Some(self.max_message_size))
                .max_message_size(Some(self.max_message_size));
            let ws = accept_hdr_async_with_config(
                conn,
                move |req: &Request, response: Response| {
                    policy.check(req).map_err(|status| {
                        let mut error = ErrorResponse::new(Some(status.to_string()));
                        *error.status_mut() = status;
                        error
                    })?;
                    Ok(response)
                },
                Some(config),
            )
            .await
            .map_err(io_error)?;
            Ok(Box::new(WsIo {
                ws,
                pending: Bytes::new(),
            }) as BoxIo)
        })
        .await
    }
}

fn io_error(err: Error) -> io::Error {
    match err {
        Error::Io(err) => err,
        Error::AlreadyClosed | Error::ConnectionClosed => io::ErrorKind::BrokenPipe.into(),
        err => io::Error::new(io::ErrorKind::InvalidData, err),
    }
}

const FRAME_CHUNK: usize = 16 * 1024;

/// No detached workers or unbounded channels. A stream may contain multiple
/// NATS commands per message, or one command spread across multiple messages.
/// Tungstenite assembles continuation frames and supplies ping/close replies.
struct WsIo {
    ws: WebSocketStream<BoxIo>,
    pending: Bytes,
}

impl AsyncRead for WsIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        while self.pending.is_empty() {
            match ready!(Pin::new(&mut self.ws).poll_next(cx)) {
                None => return Poll::Ready(Ok(())),
                Some(Err(err)) => return Poll::Ready(Err(io_error(err))),
                Some(Ok(msg @ (Message::Binary(_) | Message::Text(_)))) => {
                    self.pending = msg.into_data()
                }
                // Poll again: tungstenite flushes the automatic response on
                // the next read and signals EOF on close.
                Some(Ok(_)) => continue,
            }
        }
        let len = self.pending.len().min(buf.remaining());
        buf.put_slice(&self.pending.split_to(len));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for WsIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let mut ws = Pin::new(&mut self.ws);
        ready!(ws.as_mut().poll_ready(cx)).map_err(io_error)?;
        let len = FRAME_CHUNK.min(buf.len());
        ws.start_send(Message::Binary(Bytes::copy_from_slice(&buf[..len])))
            .map_err(io_error)?;
        Poll::Ready(Ok(len))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.ws).poll_flush(cx).map_err(io_error)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(Pin::new(&mut self.ws).poll_close(cx)).map_err(io_error)?;
        Pin::new(self.ws.get_mut()).poll_shutdown(cx)
    }
}
