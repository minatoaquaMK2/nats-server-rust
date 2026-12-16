//! Optional loopback-only CPU profiling, in the pprof protobuf wire format.
//! This is an actual sampling profiler. Go runtime-only views are not emulated.
use std::{io, net::IpAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

pub const AVAILABLE: bool = cfg!(all(target_os = "linux", target_arch = "x86_64"));
pub fn profile_host(host: &str) -> Result<IpAddr, String> {
    if host.eq_ignore_ascii_case("localhost") {
        return Ok(IpAddr::from([127, 0, 0, 1]));
    }
    let ip = host
        .parse::<IpAddr>()
        .map_err(|_| "profiling requires a numeric loopback address or localhost")?;
    match ip {
        IpAddr::V4(a) if a.is_unspecified() => Ok(std::net::Ipv4Addr::LOCALHOST.into()),
        IpAddr::V6(a) if a.is_unspecified() => Ok(std::net::Ipv6Addr::LOCALHOST.into()),
        a if a.is_loopback() => Ok(a),
        _ => Err("the native CPU profiler is limited to loopback".into()),
    }
}
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
async fn collect(seconds: u64) -> io::Result<Vec<u8>> {
    use flate2::{write::GzEncoder, Compression};
    use pprof::{protos::Message, ProfilerGuardBuilder};
    use std::io::Write;
    // The underlying SIGPROF timer is process-wide; never start two guards.
    static SLOT: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
    let guard = SLOT
        .try_acquire()
        .map_err(|_| io::Error::new(io::ErrorKind::WouldBlock, "busy"))?;
    let profiler = tokio::task::spawn_blocking(|| {
        ProfilerGuardBuilder::default()
            .frequency(99)
            .blocklist(&["libc", "libgcc", "pthread", "libunwind"])
            .build()
            .map_err(|e| io::Error::other(e.to_string()))
    })
    .await
    .map_err(io::Error::other)??;
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    tokio::task::spawn_blocking(move || {
        let _slot = guard;
        let data = profiler
            .report()
            .build()
            .and_then(|report| report.pprof())
            .map_err(|e| io::Error::other(e.to_string()))?;
        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        gzip.write_all(&data.encode_to_vec())?;
        gzip.finish()
    })
    .await
    .map_err(io::Error::other)?
}
#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
async fn collect(_: u64) -> io::Result<Vec<u8>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "CPU profiling needs Linux x86-64",
    ))
}
fn duration(query: &str) -> Option<u64> {
    let mut value = None;
    for pair in query.split('&').filter(|v| !v.is_empty()) {
        if let Some(n) = pair.strip_prefix("seconds=") {
            if value.is_some() {
                return None;
            }
            value = Some(n.parse::<u64>().ok()?);
        }
    }
    Some(value.unwrap_or(30)).filter(|n| (1..=300).contains(n))
}
async fn response(
    stream: &mut TcpStream,
    status: &str,
    mime: &str,
    headers: &str,
    body: &[u8],
) -> io::Result<()> {
    let line=format!("HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\n{headers}Connection: close\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\r\n",body.len());
    timeout(Duration::from_secs(5), async {
        stream.write_all(line.as_bytes()).await?;
        stream.write_all(body).await?;
        stream.shutdown().await
    })
    .await?
}
async fn serve(mut stream: TcpStream) -> io::Result<()> {
    let mut buf = [0u8; 8192];
    let n = timeout(Duration::from_secs(5), async {
        let mut n = 0;
        while n < buf.len() {
            let count = stream.read(&mut buf[n..]).await?;
            if count == 0 {
                break;
            }
            n += count;
            if buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        Ok::<usize, io::Error>(n)
    })
    .await??;
    let req = std::str::from_utf8(&buf[..n]).unwrap_or_default();
    if !req.contains("\r\n\r\n") {
        return Ok(());
    }
    let mut words = req
        .lines()
        .next()
        .unwrap_or_default()
        .split_ascii_whitespace();
    if words.next() != Some("GET") {
        return response(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain",
            "Allow: GET\r\n",
            b"GET required\n",
        )
        .await;
    }
    let target = words.next().unwrap_or_default();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match path{
        "/debug/pprof"=>response(&mut stream,"301 Moved Permanently","text/plain","Location: /debug/pprof/\r\n",b"").await,
        "/debug/pprof/"=>response(&mut stream,"200 OK","text/html; charset=utf-8","",
            b"<!doctype html><title>Native Rust CPU profiler</title><h1>/debug/pprof/</h1><a href=\"profile?seconds=30\">profile</a> (CPU, gzip protobuf)<p>Use ?seconds=1..300. Go runtime-only views are not available.</p>").await,
        "/debug/pprof/profile"=>{
            let Some(seconds)=duration(query) else{return response(&mut stream,"400 Bad Request","text/plain","",b"seconds must be 1..300\n").await};
            match collect(seconds).await {
                Ok(profile)=>response(&mut stream,"200 OK","application/octet-stream","Content-Disposition: attachment; filename=\"profile\"\r\n",&profile).await,
                Err(e) if e.kind()==io::ErrorKind::WouldBlock=>response(&mut stream,"409 Conflict","text/plain","",b"CPU profile already in progress\n").await,
                Err(_)=>response(&mut stream,"500 Internal Server Error","text/plain","",b"could not collect profile\n").await
            }
        }
        _=>response(&mut stream,"404 Not Found","text/plain","",b"not supported by the native CPU profiler\n").await,
    }
}
pub async fn run(listener: TcpListener) {
    let mut tasks = tokio::task::JoinSet::new();
    while let Ok((stream, peer)) = listener.accept().await {
        while tasks.try_join_next().is_some() {}
        if peer.ip().is_loopback() && tasks.len() < 16 {
            tasks.spawn(async move {
                let _ = serve(stream).await;
            });
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn limited_sampling_endpoint() {
        assert_eq!(duration(""), Some(30));
        assert_eq!(duration("seconds=5"), Some(5));
        assert!(duration("seconds=0").is_none());
        assert!(duration("seconds=1&seconds=2").is_none());
        assert!(duration("seconds=301").is_none());
        assert!(profile_host("0.0.0.0").unwrap().is_loopback());
        assert!(profile_host("::").unwrap().is_loopback());
        assert!(profile_host("192.0.2.3").is_err());
    }
}
