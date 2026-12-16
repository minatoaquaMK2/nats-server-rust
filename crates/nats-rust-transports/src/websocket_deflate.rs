// SPDX-License-Identifier: Apache-2.0
//! Opt-in RFC 7692. Hyper owns the HTTP/1.1 upgrade and retains any bytes
//! already read; yawc owns extension negotiation and capped (de)compression.
//! TLS, origin policy, NATS credentials and message limits remain caller-owned.
use super::{invalid, BoxIo, Policy, FRAME_CHUNK};
use bytes::Bytes;
use futures_util::Sink;
use hyper::{
    body::Incoming, header, server::conn::http1, service::service_fn, Method, Request, StatusCode,
    Version,
};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    future, io,
    pin::Pin,
    sync::Mutex,
    task::{ready, Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::oneshot,
};
use yawc::{
    CompressionLevel, Frame, HttpResponse, HttpWebSocket, OpCode, Options, UpgradeFut, WebSocket,
    WebSocketError,
};

fn has_token(headers: &hyper::HeaderMap, field: header::HeaderName, token: &str) -> bool {
    headers.get_all(field).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    })
}

fn check(policy: &Policy, req: &Request<Incoming>) -> Result<(), StatusCode> {
    policy.check(req)?;
    if req.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let headers = req.headers();
    if req.version() != Version::HTTP_11
        || !has_token(headers, header::CONNECTION, "upgrade")
        || !has_token(headers, header::UPGRADE, "websocket")
        || headers.contains_key(header::TRANSFER_ENCODING)
        || headers
            .get(header::CONTENT_LENGTH)
            .is_some_and(|len| len.as_bytes() != b"0")
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

pub(super) async fn accept(conn: BoxIo, policy: Policy, size: usize) -> io::Result<BoxIo> {
    let options = Options::default()
        // Both wire frames and expanded messages are bounded by the configured
        // limit. yawc applies the remaining message budget during inflation.
        .with_limits(size, size)
        .with_read_buffer_capacity(FRAME_CHUNK)
        .with_write_buffer_capacity(FRAME_CHUNK)
        .with_backpressure_boundary(4 * FRAME_CHUNK)
        .with_utf8()
        .with_compression_level(CompressionLevel::fast())
        .server_no_context_takeover()
        .client_no_context_takeover();

    let (send, result) = oneshot::channel::<Result<UpgradeFut, StatusCode>>();
    let send = Mutex::new(Some(send));
    let upgrade = service_fn(move |mut req| {
        let mut response = HttpResponse::default();
        let outcome = check(&policy, &req)
            .and_then(|()| {
                WebSocket::upgrade_with_options(&mut req, options.clone())
                    .map_err(|_| StatusCode::BAD_REQUEST)
            })
            .map(|(mut accepted, upgraded)| {
                accepted
                    .headers_mut()
                    .extend(policy.response_headers.clone());
                response = accepted;
                upgraded
            })
            .inspect_err(|&status| *response.status_mut() = status);

        if let Some(send) = send.lock().ok().and_then(|mut guard| guard.take()) {
            let _ = send.send(outcome);
        } else {
            response = HttpResponse::default();
            *response.status_mut() = StatusCode::BAD_REQUEST;
        }
        future::ready(Ok::<_, Infallible>(response))
    });
    http1::Builder::new()
        .keep_alive(false)
        .auto_date_header(false)
        .max_buf_size(16 * 1024)
        .max_headers(128)
        .serve_connection(TokioIo::new(conn), upgrade)
        .with_upgrades()
        .await
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;

    let ws = result
        .await
        .map_err(|_| invalid("missing WebSocket upgrade"))?
        .map_err(invalid)?
        .await
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    Ok(Box::new(DeflateIo {
        ws,
        pending: Bytes::new(),
    }))
}

fn io_error(err: WebSocketError) -> io::Error {
    match err {
        WebSocketError::IoError(err) => err,
        WebSocketError::ConnectionClosed => io::ErrorKind::BrokenPipe.into(),
        err => io::Error::new(io::ErrorKind::InvalidData, err),
    }
}

struct DeflateIo {
    ws: HttpWebSocket,
    pending: Bytes,
}

impl AsyncRead for DeflateIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        while self.pending.is_empty() {
            match ready!(self.ws.poll_next_frame(cx)) {
                Err(WebSocketError::ConnectionClosed) => return Poll::Ready(Ok(())),
                Err(err) => return Poll::Ready(Err(io_error(err))),
                Ok(frame) if matches!(frame.opcode(), OpCode::Binary | OpCode::Text) => {
                    self.pending = frame.into_payload();
                }
                Ok(frame) if frame.payload().len() > 125 => {
                    return Poll::Ready(Err(invalid("oversized WebSocket control frame")));
                }
                // The library replies to Ping/Close and flushes on its next poll.
                Ok(_) => continue,
            }
        }
        let len = self.pending.len().min(buf.remaining());
        buf.put_slice(&self.pending.split_to(len));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for DeflateIo {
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
        ws.start_send(Frame::binary(Bytes::copy_from_slice(&buf[..len])))
            .map_err(io_error)?;
        Poll::Ready(Ok(len))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.ws).poll_flush(cx).map_err(io_error)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.ws).poll_close(cx).map_err(io_error)
    }
}
