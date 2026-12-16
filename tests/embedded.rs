use nats_server_rust::{Options, Server};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::{timeout, Duration},
};
#[tokio::test]
async fn independent_instances_and_non_disruptive_reload() {
    timeout(Duration::from_secs(5), async {
        let a = Server::start(Options::localhost()).await.unwrap();
        let b = Server::start(Options::localhost()).await.unwrap();
        assert_ne!(a.server_id(), b.server_id());
        assert_ne!(a.local_addr(), b.local_addr());
        let mut conn = BufReader::new(TcpStream::connect(a.local_addr()).await.unwrap());
        let mut line = String::new();
        conn.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("INFO "));
        conn.write_all(
            b"CONNECT {\"verbose\":false}\r\nSUB local 1\r\nPUB local 4\r\ntest\r\nPING\r\n",
        )
        .await
        .unwrap();
        for expected in ["MSG local 1 4\r\n", "test\r\n", "PONG\r\n"] {
            line.clear();
            conn.read_line(&mut line).await.unwrap();
            assert_eq!(line, expected)
        }
        assert_eq!(a.report("/varz").unwrap()["in_msgs"], 1);
        assert_eq!(b.report("/varz").unwrap()["in_msgs"], 0);
        a.reload(Options::localhost().max_payload(64000)).unwrap();
        assert_eq!(a.report("/varz").unwrap()["max_payload"], 64000);
        let addr = a.local_addr();
        a.shutdown().await.unwrap();
        let mut rest = String::new();
        assert_eq!(conn.read_line(&mut rest).await.unwrap(), 0);
        let c = Server::start(Options::localhost().listen(addr))
            .await
            .unwrap();
        assert_eq!(c.local_addr(), addr);
        b.shutdown().await.unwrap();
        c.shutdown().await.unwrap();
    })
    .await
    .expect("shutdown or delivery timeout");
}
#[tokio::test]
async fn disk_locks_released_on_shutdown() {
    let td = tempfile::tempdir().unwrap();
    let cfg = Options::localhost().jetstream(td.path());
    let a = Server::start(cfg.clone()).await.unwrap();
    assert!(Server::start(cfg.clone()).await.is_err());
    a.shutdown().await.unwrap();
    Server::start(cfg).await.unwrap().shutdown().await.unwrap();
}

#[tokio::test]
async fn first_protocol_one_pong_refreshes_client_info_once() {
    timeout(Duration::from_secs(5), async {
        let server = Server::start(Options::localhost()).await.unwrap();
        let mut conn =
            BufReader::new(TcpStream::connect(server.local_addr()).await.unwrap()).lines();
        let initial = conn.next_line().await.unwrap().unwrap();
        let initial: serde_json::Value =
            serde_json::from_str(initial.strip_prefix("INFO ").unwrap()).unwrap();
        assert!(initial.get("connect_info").is_none());
        conn.get_mut()
            .write_all(b"CONNECT {\"verbose\":false,\"protocol\":1}\r\nPING\r\nPING\r\nPING\r\n")
            .await
            .unwrap();
        assert_eq!(conn.next_line().await.unwrap().unwrap(), "PONG");
        let update = conn.next_line().await.unwrap().unwrap();
        let update: serde_json::Value =
            serde_json::from_str(update.strip_prefix("INFO ").unwrap()).unwrap();
        assert_eq!(update["connect_info"], true);
        assert_eq!(update["remote_account"], "$G");
        assert_eq!(update["client_id"], initial["client_id"]);
        assert!(update.get("acc_is_sys").is_none());
        for _ in 0..2 {
            assert_eq!(conn.next_line().await.unwrap().unwrap(), "PONG");
        }
        server.shutdown().await.unwrap();
    })
    .await
    .expect("first PONG refresh timeout");
}
