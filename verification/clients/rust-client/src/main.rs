use async_nats::{HeaderMap, RequestErrorKind};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::time::timeout;

async fn subscription_barrier(connection: &async_nats::Client, name: &str, deadline: Duration) -> Result<(), Box<dyn std::error::Error>> {
    // async-nats flush waits for socket flush, not for the broker to process SUB.
    // A no-responders reply proves that this connection's earlier SUB was processed.
    let error = timeout(deadline, connection.request(name.to_owned(), "".into())).await?.unwrap_err();
    assert_eq!(error.kind(), RequestErrorKind::NoResponders);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::args().nth(1).ok_or("usage: nats-compat-official-client nats://127.0.0.1:4222")?;
    let writer = async_nats::connect(&url).await?;
    let reader = async_nats::connect(&url).await?;
    let t = Duration::from_secs(3);
    let mut sub = reader.subscribe("rustprobe.>").await?;
    subscription_barrier(&reader, "barrier.probe.one", t).await?;
    let mut headers = HeaderMap::new();
    headers.insert("Probe-Header", "preserved");
    writer.publish_with_headers("rustprobe.headers", headers, b"\0bytes\r\n".as_slice().into()).await?;
    writer.flush().await?;
    let msg = timeout(t, sub.next()).await?.ok_or("subscription ended")?;
    assert_eq!(msg.payload.as_ref(), b"\0bytes\r\n");
    assert_eq!(msg.headers.ok_or("headers absent")?.get("Probe-Header").ok_or("header absent")?.as_str(), "preserved");
    println!("PASS async-nats wildcard + header + binary");
    let mut echo = reader.subscribe("echo.probe").await?;
    subscription_barrier(&reader, "barrier.probe.two", t).await?;
    let handler = tokio::spawn(async move {
        let request = echo.next().await.expect("request");
        reader.publish(request.reply.expect("reply inbox"), request.payload).await.expect("reply publish");
        reader.flush().await.expect("reply flush");
    });
    let reply = timeout(t, writer.request("echo.probe", b"echo".as_slice().into())).await??;
    assert_eq!(reply.payload.as_ref(), b"echo");
    handler.await?;
    let error = timeout(t, writer.request("missing.probe", b"nobody".as_slice().into())).await?.unwrap_err();
    assert_eq!(error.kind(), RequestErrorKind::NoResponders);
    println!("PASS async-nats request/reply and no responders");
    Ok(())
}
