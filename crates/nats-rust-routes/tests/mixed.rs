//! Direct TCP exchange with the upstream server. This is a test-only dependency;
//! no Go binary is needed in production. Enable with NATS_GO_ORACLE and --ignored.
mod common;
use bytes::Bytes;
use common::*;
use nats_rust_routes::{GatewayConfig, LeafConfig, Publication, Routes};
use std::{
    fs,
    net::{SocketAddr, TcpListener as Reservation},
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::{sleep, timeout},
};

struct Go {
    server: Child,
    config: PathBuf,
    ports: PathBuf,
}

impl Drop for Go {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
        let _ = fs::remove_file(&self.config);
        let _ = fs::remove_file(&self.ports);
        if let Some(dir) = self.config.parent() {
            let _ = fs::remove_dir(dir);
        }
    }
}

struct Client(BufReader<TcpStream>);

impl Client {
    async fn send(&mut self, data: &[u8]) {
        self.0.get_mut().write_all(data).await.unwrap();
    }
    async fn line(&mut self) -> String {
        loop {
            let mut text = String::new();
            timeout(Duration::from_secs(3), self.0.read_line(&mut text))
                .await
                .expect("Go timeout")
                .unwrap();
            assert!(!text.is_empty(), "Go closed client");
            if text == "PING\r\n" {
                self.send(b"PONG\r\n").await;
            } else {
                return text;
            }
        }
    }
    async fn ping(&mut self) {
        self.send(b"PING\r\n").await;
        assert_eq!(self.line().await, "PONG\r\n");
    }
    async fn received(&mut self, expected: &str, body: &[u8]) {
        let line = self.line().await;
        assert_eq!(line, format!("{expected}\r\n"));
        let mut bytes = vec![0; body.len() + 2];
        timeout(Duration::from_secs(3), self.0.read_exact(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes, [body, b"\r\n"].concat().as_slice());
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Route,
    GoDefaults,
    Pool,
    Pinned,
    Leaf,
    Gateway,
}

async fn launch(reservation: Reservation, dial: Option<SocketAddr>, kind: Mode) -> (Go, Client) {
    let path = std::env::var_os("NATS_GO_ORACLE")
        .expect("set NATS_GO_ORACLE to upstream nats-server v2.15.4");
    let route = reservation.local_addr().unwrap();
    let path = PathBuf::from(path);
    let dir = std::env::temp_dir().join(format!(
        "nats-link-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    ));
    fs::create_dir(&dir).unwrap();
    let filename = dir.join("oracle.conf");
    // Let Go bind a random client port and consume its PID-specific ports
    // report. Releasing a reserved client port before spawn can race another
    // fixture and accidentally connect to that process's route listener.
    let client = "127.0.0.1:-1";
    let routes = dial
        .map(|addr| format!("routes: [\"nats-route://{addr}\"]"))
        .unwrap_or_default();
    let mode = match kind {
        Mode::GoDefaults => "",
        Mode::Pool => "pool_size: 3\n  compression: off",
        Mode::Pinned => "pool_size: 3\n  accounts: [P]\n  compression: off",
        _ => "pool_size: -1\n  compression: off",
    };
    let config = format!("server_name: ORACLE\nlisten: '{client}'\ncluster {{\n  name: TESTCLUSTER\n  listen: '{route}'\n  {mode}\n  {routes}\n}}\n");
    let config = if kind == Mode::Pinned {
        let users =
            "accounts {P {users: [{user: fixture, password: local}]}}\nno_auth_user: fixture\n";
        format!("{config}{users}")
    } else if kind == Mode::Gateway {
        let remote = dial
            .map(|a| format!("gateways: [{{name: RUSTGW, urls: ['nats://{a}']}}]"))
            .unwrap_or_default();
        format!("server_name: ORACLE\nlisten: '{client}'\ngateway {{\n  name: GOGW\n  listen: '{route}'\n  {remote}\n}}\n")
    } else if kind == Mode::Leaf {
        let body = match dial {
            Some(addr) => format!("remotes: [{{url: 'nats://{addr}'}}]"),
            None => format!("listen: '{route}'"),
        };
        format!("server_name: ORACLE\nlisten: '{client}'\nleafnodes {{ {body} }}\n")
    } else {
        config
    };
    fs::write(&filename, config).unwrap();
    let mut command = Command::new(&path);
    command
        .arg("-c")
        .arg(&filename)
        .arg("--ports_file_dir")
        .arg(&dir)
        .stdout(Stdio::null());
    if std::env::var_os("ROUTE_TRACE").is_some() {
        command.arg("-DV");
    }
    drop(reservation);
    let server = command.spawn().unwrap();
    let ports = dir.join(format!(
        "{}_{}.ports",
        path.file_name().unwrap().to_string_lossy(),
        server.id()
    ));
    let mut go = Go {
        server,
        config: filename,
        ports,
    };
    let socket = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(exit) = go.server.try_wait().unwrap() {
                panic!("oracle exited: {exit}");
            }
            if let Ok(data) = fs::read(&go.ports) {
                if let Ok(info) = serde_json::from_slice::<serde_json::Value>(&data) {
                    let endpoint = info["nats"][0]
                        .as_str()
                        .and_then(|url| url.strip_prefix("nats://"))
                        .and_then(|s| s.parse::<SocketAddr>().ok())
                        .expect("oracle client address");
                    assert!(endpoint.ip().is_loopback());
                    break TcpStream::connect(endpoint).await.unwrap();
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Go startup timeout");
    let mut conn = Client(BufReader::new(socket));
    assert!(conn.line().await.starts_with("INFO "));
    conn.send(b"CONNECT {\"verbose\":false,\"pedantic\":false,\"headers\":true}\r\n")
        .await;
    conn.ping().await;
    (go, conn)
}

async fn exercise(route: &Routes, inbox: &mut Inbox, client: &mut Client) {
    client
        .send(b"SUB foo.> 1\r\nSUB foo.* groupA 2\r\nSUB _INBOX.go 3\r\n")
        .await;
    client.ping().await;
    until(|| {
        route.count() == if route.is_gateway() { 2 } else { 1 }
            && route.has_interest("$G", "_INBOX.go")
    })
    .await;

    // Establish a bidirectional interest barrier without a fixed delay. Retry
    // only the isolated marker until Go has received the initial snapshot.
    timeout(Duration::from_secs(3), async {
        loop {
            client.send(b"PUB marker 0\r\n\r\n").await;
            client.ping().await;
            if let Ok(Some(marker)) = timeout(Duration::from_millis(100), inbox.recv()).await {
                assert_eq!(marker.subject, "marker");
                break;
            }
        }
    })
    .await
    .expect("Go did not learn Rust interests");

    // Go client -> Go server -> Rust with overlapping ordinary + queue interest.
    client
        .send(b"PUB input.raw _INBOX.go 7\r\nabc\r\n\0\x81\r\n")
        .await;
    let mut want = publication("input.raw");
    want.reply = Some("_INBOX.go".into());
    want.queues = vec!["work".into()];
    assert_eq!(next(inbox).await, want);

    // Rust -> Go, ordinary request/reply.
    let mut response = publication("_INBOX.go");
    response.payload = Bytes::from_static(b"yes");
    assert!(route.publish(response));
    client.received("MSG _INBOX.go 3 3", b"yes").await;

    // NATS headers, binary payloads, queue and no-reply form in both directions.
    let headers = b"NATS/1.0\r\nX: y\r\n\r\n";
    let payload = b"\x00\xff\r\n!";
    let body = [headers.as_slice(), payload.as_slice()].concat();
    client
        .send(format!("HPUB input.bin {} {}\r\n", headers.len(), body.len()).as_bytes())
        .await;
    client.send(&body).await;
    client.send(b"\r\n").await;
    let mut p = Publication {
        subject: "input.bin".into(),
        payload: Bytes::from_static(payload),
        headers: Bytes::from_static(headers),
        queues: vec!["work".into()],
        ..Publication::default()
    };
    assert_eq!(next(inbox).await, p);
    p.subject = "foo.bin".into();
    p.reply = Some("input.reply".into());
    p.queues.clear();
    assert!(route.publish(p));
    // Upstream route dispatches ordinary matches before queue matches.
    for sid in [1, 2] {
        client
            .received(
                &format!(
                    "HMSG foo.bin {sid} input.reply {} {}",
                    headers.len(),
                    body.len()
                ),
                &body,
            )
            .await;
    }
    client.ping().await;
    client.send(b"PUB input.reply 2\r\nok\r\n").await;
    let p = next(inbox).await;
    assert_eq!(p.subject, "input.reply");
    assert_eq!(p.payload, "ok");
    assert_eq!(p.queues, ["work"]);

    assert!(route.publish_skipping(publication("foo.one"), &["groupA".into()]));
    client.received("MSG foo.one 1 7", b"abc\r\n\0\x81").await;
    client.ping().await;

    client.send(b"UNSUB 1\r\nUNSUB 2\r\n").await;
    client.ping().await;
    until(|| !route.has_interest("$G", "foo.one")).await;
    assert!(!route.publish(publication("foo.none")));
    assert!(route.has_interest("$G", "_INBOX.go"));
    assert!(!route.has_interest("OTHER", "_INBOX.go"));
}

async fn run(go_dials: bool, kind: Mode) {
    // Serialize the short socket-reservation to startup interval; the actual
    // traffic checks can run concurrently after each oracle reports readiness.
    static START: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let guard = START.lock().await;
    let reservation = Reservation::bind("127.0.0.1:0").unwrap();
    let addr = reservation.local_addr().unwrap();
    let mut cfg = config('R');
    if !go_dials {
        cfg.seeds.push(addr);
    }
    let (routes, mut inbox) = if kind == Mode::Gateway {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let cfg = GatewayConfig {
            server_id: cfg.server_id,
            server_name: cfg.server_name,
            listen: cfg.listen,
            name: "RUSTGW".into(),
            remote: (!go_dials).then(|| ("GOGW".into(), addr)),
            max_payload: cfg.max_payload,
        };
        let routes = Routes::start_gateway(cfg, tx).await.unwrap();
        assert!(routes.is_gateway());
        (routes, rx)
    } else if kind == Mode::Leaf {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let leaf = LeafConfig {
            server_id: cfg.server_id,
            server_name: cfg.server_name,
            listen: go_dials.then_some(cfg.listen),
            remotes: cfg.seeds,
            max_payload: cfg.max_payload,
        };
        let routes = Routes::start_leaf(leaf, tx).await.unwrap();
        assert!(routes.is_leaf());
        assert_eq!(routes.listener_addr().is_some(), go_dials);
        (routes, rx)
    } else {
        node(cfg).await
    };
    routes.subscribe("$G", "input.*", None);
    routes.subscribe("$G", "input.>", Some("work"));
    routes.subscribe("$G", "marker", None);
    let (go, mut client) = launch(reservation, go_dials.then(|| routes.local_addr()), kind).await;
    drop(guard);
    exercise(&routes, &mut inbox, &mut client).await;
    let peers = routes.peers();
    if kind == Mode::Gateway {
        assert_eq!(peers.len(), 2);
        assert_eq!(peers.iter().filter(|p| p.dialed).count(), 1);
        assert!(peers.iter().all(|p| p.gateway == "GOGW"));
    } else {
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].dialed, !go_dials);
    }
    assert!(peers.iter().map(|p| p.in_msgs).sum::<u64>() >= 4);
    assert_eq!(peers.iter().map(|p| p.in_bytes).sum::<u64>(), 7 + 23 + 2);
    assert_eq!(peers.iter().map(|p| p.out_msgs).sum::<u64>(), 3);
    assert_eq!(peers.iter().map(|p| p.out_bytes).sum::<u64>(), 3 + 23 + 7);
    drop(go);
    until(|| routes.count() == 0).await;
    assert!(!routes.has_interest("$G", "_INBOX.go"));
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn go_dials_rust() {
    run(true, Mode::Route).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn rust_dials_go() {
    run(false, Mode::Route).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn go_defaults_dial_rust_legacy_link() {
    run(true, Mode::GoDefaults).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn rust_dials_go_defaults_legacy_link() {
    run(false, Mode::GoDefaults).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn go_leaf_connects_to_rust_hub() {
    run(true, Mode::Leaf).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn rust_leaf_connects_to_go_hub() {
    run(false, Mode::Leaf).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn go_gateway_dials_rust() {
    run(true, Mode::Gateway).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn rust_gateway_dials_go() {
    run(false, Mode::Gateway).await;
}

async fn pooled(go_dials: bool, pinned: bool) {
    let reservation = Reservation::bind("127.0.0.1:0").unwrap();
    let addr = reservation.local_addr().unwrap();
    let mut cfg = config('R');
    if !go_dials {
        cfg.seeds.push(addr);
    }
    let mut accounts = vec!["$SYS".into()];
    if pinned {
        accounts.push("P".into());
    }
    let count = 3 + accounts.len();
    let options = nats_rust_routes::RouteOptions {
        pool_size: Some(3),
        pinned_accounts: accounts,
        ..Default::default()
    };
    let (tx, mut inbox) = tokio::sync::mpsc::unbounded_channel();
    let route = Routes::start_with_options(cfg, tx, "127.0.0.1:4111".parse().unwrap(), options)
        .await
        .unwrap();
    let account = if pinned { "P" } else { "$G" };
    route.subscribe(account, "toward.rust", Some("work"));
    route.subscribe(account, "warm.rust", None);
    let (_server, mut client) = launch(
        reservation,
        go_dials.then_some(route.local_addr()),
        if pinned { Mode::Pinned } else { Mode::Pool },
    )
    .await;
    client.send(b"SUB toward.go 1\r\n").await;
    client.ping().await;
    until(|| route.count() == count && route.has_interest(account, "toward.go")).await;
    timeout(Duration::from_secs(3), async {
        loop {
            client.send(b"PUB warm.rust 0\r\n\r\n").await;
            client.ping().await;
            if let Ok(Some(marker)) = timeout(Duration::from_millis(100), inbox.recv()).await {
                assert_eq!(marker.account, account);
                assert_eq!(marker.subject, "warm.rust");
                break;
            }
        }
    })
    .await
    .unwrap();
    client
        .send(b"PUB toward.rust reply 7\r\nabc\r\n\0\x81\r\n")
        .await;
    let mut want = publication("toward.rust");
    want.account = account.into();
    want.queues = vec!["work".into()];
    want.reply = Some("reply".into());
    assert_eq!(next(&mut inbox).await, want);
    let mut back = publication("toward.go");
    back.account = account.into();
    back.headers = Bytes::from_static(b"NATS/1.0\r\n\r\n");
    assert!(route.publish(back.clone()));
    let mut body = back.headers.to_vec();
    body.extend_from_slice(&back.payload);
    client.received("HMSG toward.go 1 12 19", &body).await;
    let lanes = route.peers();
    assert_eq!(lanes.len(), count);
    let used: Vec<_> = lanes.iter().filter(|p| p.out_msgs == 1).collect();
    assert_eq!(used.len(), 1);
    assert_eq!(used[0].account.as_deref(), pinned.then_some("P"));
    assert!(used[0].in_msgs >= 2);
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn rust_to_go_explicit_pool() {
    pooled(false, false).await;
    pooled(false, true).await;
}

#[tokio::test]
#[ignore = "requires NATS_GO_ORACLE"]
async fn go_to_rust_explicit_pool() {
    pooled(true, false).await;
    pooled(true, true).await;
}
