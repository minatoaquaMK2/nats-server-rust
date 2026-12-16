//! Real loopback sockets with fresh local fixture certificates, never private
//! key material checked into the source tree. No external services required.
use futures_util::{SinkExt, StreamExt};
use nats_rust_transports::{BoxIo, Tls, TlsConfig, TlsOptions, WsConfig};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::{fs, io, sync::Arc, time::Duration};
use tempfile::{tempdir, TempDir};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_rustls::{
    rustls::{self, pki_types::PrivatePkcs8KeyDer, ClientConfig, RootCertStore},
    TlsConnector,
};
use tokio_tungstenite::{
    client_async,
    tungstenite::{
        client::IntoClientRequest,
        protocol::frame::{
            coding::{Data, OpCode},
            Frame,
        },
        Error, Message,
    },
};

const WAIT: Duration = Duration::from_secs(3);
const INFO: &[u8] = b"INFO {\"tls_required\":true}\r\n";

struct Fixture {
    _dir: TempDir,
    config: TlsConfig,
    client: TlsConnector,
}

fn fixture(client_certificate: bool) -> Fixture {
    let dir = tempdir().unwrap();
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::default();
    ca.distinguished_name
        .push(DnType::CommonName, "NATS transport unit CA");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let root = ca.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca, ca_key);
    let server_key = KeyPair::generate().unwrap();
    let server = CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&server_key, &issuer)
        .unwrap();
    let config = TlsConfig {
        cert_file: dir.path().join("leaf.pem"),
        key_file: dir.path().join("key.pem"),
        ca_file: Some(dir.path().join("ca.pem")),
        verify: false,
        handshake_first: false,
        timeout: WAIT,
    };
    fs::write(&config.cert_file, server.pem()).unwrap();
    fs::write(&config.key_file, server_key.serialize_pem()).unwrap();
    fs::write(config.ca_file.as_ref().unwrap(), root.pem()).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(root.der().clone()).unwrap();
    let builder = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots);
    let client = if client_certificate {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["client.test".into()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        builder
            .with_client_auth_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap()
    } else {
        builder.with_no_client_auth()
    };
    Fixture {
        _dir: dir,
        config,
        client: TlsConnector::from(Arc::new(client)),
    }
}

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (server, client)
}

async fn expect<S: AsyncRead + Unpin>(io: &mut S, data: &[u8]) {
    let mut buf = vec![0; data.len()];
    timeout(WAIT, io.read_exact(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(buf, data);
}

async fn check_tls(first: bool, fallback: bool, verify: bool, optional: bool, cert: bool) {
    let mut f = fixture(cert);
    f.config.handshake_first = first || fallback;
    f.config.verify = verify;
    let options = TlsOptions {
        verify_optional: optional,
        tls13_only: true,
        info_fallback: fallback.then_some(Duration::from_millis(150)),
    };
    let tls = Tls::with_options(&f.config, options).unwrap();
    let (server, mut client) = pair().await;
    let task = tokio::spawn(async move {
        let mut io = tls.accept(server, INFO).await.unwrap();
        expect(&mut io, b"PING\r\n").await;
        io.write_all(b"PONG\r\n").await.unwrap();
        io.flush().await.unwrap();
        io.shutdown().await.unwrap();
    });
    if !first {
        expect(&mut client, INFO).await;
    }
    let mut client = f
        .client
        .connect("localhost".try_into().unwrap(), client)
        .await
        .unwrap();
    if first {
        expect(&mut client, INFO).await;
    }
    client.write_all(b"PING\r\n").await.unwrap();
    client.flush().await.unwrap();
    expect(&mut client, b"PONG\r\n").await;
    task.await.unwrap();
}

#[tokio::test]
async fn info_then_tls() {
    check_tls(false, false, false, false, false).await;
}

#[tokio::test]
async fn tls_before_info_with_client_certificate() {
    check_tls(true, false, true, false, true).await;
}

#[tokio::test]
async fn tls_first_auto_supports_both_orders() {
    check_tls(true, true, false, false, false).await;
    check_tls(false, true, false, false, false).await;
}

#[tokio::test]
async fn optional_client_certificate() {
    check_tls(false, false, false, true, true).await;
    check_tls(false, false, false, true, false).await;
}

#[tokio::test]
async fn mandatory_client_certificate_rejects_anonymous_peers() {
    let mut f = fixture(false);
    f.config.verify = true;
    let tls = Tls::new(&f.config).unwrap();
    let (server, client) = pair().await;
    let task = tokio::spawn(async move { tls.wrap(server).await });
    // TLS 1.3 may report completion locally before receipt of server alert.
    let _client = f
        .client
        .connect("localhost".try_into().unwrap(), client)
        .await;
    assert!(task.await.unwrap().is_err());
}

#[test]
fn invalid_tls_settings_are_rejected_before_binding() {
    let mut f = fixture(false);
    let other = fixture(false);
    f.config.key_file = other.config.key_file;
    assert!(Tls::new(&f.config).is_err());
    let mut f = fixture(false);
    f.config.verify = true;
    f.config.ca_file = None;
    assert!(Tls::new(&f.config).is_err());
    let f = fixture(false);
    fs::write(f.config.ca_file.as_ref().unwrap(), b"empty").unwrap();
    assert!(Tls::new(&f.config).is_err());
}

#[tokio::test]
async fn missing_handshake_times_out() {
    let mut f = fixture(false);
    f.config.timeout = Duration::from_millis(50);
    let tls = Tls::new(&f.config).unwrap();
    let (server, _client) = pair().await;
    assert!(
        matches!(tls.wrap(server).await, Err(error) if error.kind() == io::ErrorKind::TimedOut)
    );
    let mut ws = ws_config();
    ws.timeout = f.config.timeout;
    let (server, _client) = pair().await;
    assert!(
        matches!(ws.accept(server).await, Err(error) if error.kind() == io::ErrorKind::TimedOut)
    );
}

fn ws_config() -> WsConfig {
    WsConfig {
        tls: None,
        no_tls: true,
        same_origin: false,
        allowed_origins: vec![],
        response_headers: Default::default(),
        compression: false,
        max_message_size: 1024 * 1024,
        timeout: WAIT,
    }
}

#[test]
fn ws_requires_tls_unless_explicitly_disabled() {
    let mut ws = ws_config();
    ws.no_tls = false;
    assert!(ws.validate().is_err());
    ws.no_tls = true;
    ws.allowed_origins.push("ws://wrong-scheme.test".into());
    assert!(ws.validate().is_err());
    ws.allowed_origins = vec!["https://[::1]".into(), "http://example.org:8080".into()];
    ws.validate().unwrap();
}

#[test]
fn ws_headers_are_validated_even_for_programmatic_configs() {
    let mut ws = ws_config();
    ws.response_headers.insert("X-Safe".into(), "one".into());
    ws.validate().unwrap();
    for (name, value) in [
        ("x-safe", "duplicate"),
        ("sec-WebSocket-Test", "reserved"),
        ("Transfer-Encoding", "reserved"),
        ("Set-Cookie", "reserved"),
        ("Not An HTTP Field", "invalid"),
        ("X-Invalid", "first\nsecond"),
    ] {
        ws.response_headers.insert(name.into(), value.into());
        assert!(ws.validate().is_err(), "{name}");
        ws.response_headers.remove(name);
    }
    ws.response_headers
        .insert("X-Large".into(), "a".repeat(8192));
    assert!(ws.validate().is_err());
}

async fn compressed_pair(
    size: usize,
    fragment: Option<usize>,
) -> (BoxIo, yawc::WebSocket<TcpStream>) {
    let (listener, client) = pair().await;
    let mut ws = ws_config();
    ws.compression = true;
    ws.max_message_size = size;
    let server = tokio::spawn(async move { ws.accept(listener).await.unwrap() });
    let mut opts = yawc::Options::default().with_compression_level(yawc::CompressionLevel::fast());
    if let Some(fragment) = fragment {
        opts = opts.with_max_fragment_size(fragment);
    }
    let client = yawc::WebSocket::handshake("ws://localhost/nats".parse().unwrap(), client, opts)
        .await
        .unwrap();
    (server.await.unwrap(), client)
}

#[tokio::test]
async fn compressed_binary_frames_respect_the_configured_message_budget() {
    timeout(WAIT, async {
        let (mut server, mut client) = compressed_pair(512, None).await;
        let normal = vec![b'n'; 400];
        client.send(yawc::Frame::binary(normal.clone())).await.unwrap();
        let mut read = vec![0; normal.len()];
        server.read_exact(&mut read).await.unwrap();
        assert_eq!(read, normal);

        // The smaller wire representation does not permit an application
        // message exceeding the transport's intentionally tiny test budget.
        client.send(yawc::Frame::binary(vec![b'n'; 600])).await.unwrap();
        assert!(matches!(server.read(&mut [0; 1024]).await, Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }).await.unwrap();
}

#[tokio::test]
async fn compressed_continuations_share_one_message_budget() {
    timeout(WAIT, async {
        let (mut server, mut client) = compressed_pair(512, Some(128)).await;
        let normal = vec![b'f'; 400];
        client.send(yawc::Frame::binary(normal.clone())).await.unwrap();
        let mut read = vec![0; normal.len()];
        server.read_exact(&mut read).await.unwrap();
        assert_eq!(read, normal);
        client.send(yawc::Frame::binary(vec![b'f'; 600])).await.unwrap();
        assert!(matches!(server.read(&mut [0; 1024]).await, Err(e) if e.kind() == io::ErrorKind::InvalidData));
    }).await.unwrap();
}

async fn upgrade(cfg: WsConfig, url: &str, origin: Option<&str>) -> u16 {
    let (server, client) = pair().await;
    let task = tokio::spawn(async move { cfg.accept(server).await });
    let mut req = url.into_client_request().unwrap();
    if let Some(origin) = origin {
        req.headers_mut().insert("Origin", origin.parse().unwrap());
    }
    let result = client_async(req, client).await;
    assert_eq!(task.await.unwrap().is_ok(), result.is_ok());
    match result {
        Ok((_, response)) => response.status().as_u16(),
        Err(Error::Http(response)) => response.status().as_u16(),
        _ => panic!("unexpected upgrade error"),
    }
}

#[tokio::test]
async fn same_origin_and_allowlist_both_apply() {
    let mut ws = ws_config();
    ws.same_origin = true;
    ws.allowed_origins = vec!["http://example.test".into()];
    let url = "ws://example.test/tenant/nats";
    assert_eq!(upgrade(ws.clone(), url, None).await, 101);
    assert_eq!(
        upgrade(ws.clone(), url, Some("http://EXAMPLE.test:80")).await,
        101
    );
    assert_eq!(
        upgrade(ws.clone(), url, Some("https://example.test")).await,
        403
    );
    assert_eq!(
        upgrade(ws.clone(), "ws://other.test", Some("http://example.test")).await,
        403
    );
    assert_eq!(
        upgrade(ws.clone(), "ws://other.test", Some("http://other.test")).await,
        403
    );
    assert_eq!(
        upgrade(ws.clone(), "ws://example.test/mqtt", None).await,
        404
    );
    assert_eq!(upgrade(ws, "ws://example.test/leafnode", None).await, 404);
}

async fn exercise_ws(mut io: BoxIo) {
    io.write_all(INFO).await.unwrap();
    io.flush().await.unwrap();
    expect(&mut io, b"PING\r\nPUB x 3\r\n\x00\xff\x01\r\n").await;
    let bytes = vec![0xC3; 100_000];
    io.write_all(&bytes).await.unwrap();
    io.flush().await.unwrap();
    let mut byte = [0];
    assert_eq!(timeout(WAIT, io.read(&mut byte)).await.unwrap().unwrap(), 0);
}

#[tokio::test]
async fn wss_handles_continuations_control_frames_and_binary_data() {
    let f = fixture(false);
    let mut cfg = ws_config();
    cfg.tls = Some(Tls::new(&f.config).unwrap());
    cfg.no_tls = false;
    cfg.same_origin = true;
    let (server, client) = pair().await;
    let task = tokio::spawn(async move { exercise_ws(cfg.accept(server).await.unwrap()).await });
    let client = f
        .client
        .connect("localhost".try_into().unwrap(), client)
        .await
        .unwrap();
    let mut req = "wss://localhost/".into_client_request().unwrap();
    req.headers_mut()
        .insert("origin", "https://localhost".parse().unwrap());
    let (mut ws, _) = client_async(req, client).await.unwrap();
    assert_eq!(ws.next().await.unwrap().unwrap(), Message::binary(INFO));
    ws.send(Message::text("PIN")).await.unwrap();
    ws.send(Message::Frame(Frame::message(
        &b"G\r\nPUB x 3\r\n"[..],
        OpCode::Data(Data::Binary),
        false,
    )))
    .await
    .unwrap();
    ws.send(Message::Ping(b"test".to_vec().into()))
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap(),
        Message::Pong(b"test".to_vec().into())
    );
    ws.send(Message::Frame(Frame::message(
        &b"\x00\xff\x01\r\n"[..],
        OpCode::Data(Data::Continue),
        true,
    )))
    .await
    .unwrap();
    let mut data = Vec::new();
    while data.len() < 100_000 {
        let msg = timeout(WAIT, ws.next()).await.unwrap().unwrap().unwrap();
        assert!(msg.is_binary());
        data.extend_from_slice(&msg.into_data());
    }
    assert_eq!(data, vec![0xC3; 100_000]);
    ws.close(None).await.unwrap();
    assert!(matches!(
        timeout(WAIT, ws.next()).await.unwrap(),
        Some(Ok(Message::Close(_)))
    ));
    task.await.unwrap();
}
