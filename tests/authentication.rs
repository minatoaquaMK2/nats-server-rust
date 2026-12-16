use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use nats_server_rust::{Options, Server};
use nkeys::KeyPair;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::{timeout, Duration},
};

async fn greet(server: &Server) -> (BufReader<TcpStream>, Value) {
    let mut conn = BufReader::new(TcpStream::connect(server.local_addr()).await.unwrap());
    let line = receive(&mut conn).await;
    (
        conn,
        serde_json::from_str(line.strip_prefix("INFO ").unwrap()).unwrap(),
    )
}
async fn receive(c: &mut BufReader<TcpStream>) -> String {
    let mut line = String::new();
    timeout(Duration::from_secs(3), c.read_line(&mut line))
        .await
        .expect("server did not answer")
        .unwrap();
    line.trim_end_matches("\r\n").into()
}
async fn handshake(c: &mut BufReader<TcpStream>, opts: Value) -> String {
    c.write_all(format!("CONNECT {opts}\r\nPING\r\n").as_bytes())
        .await
        .unwrap();
    receive(c).await
}
#[tokio::test]
async fn nkey_challenge_and_non_reusable_proof() {
    let user = KeyPair::new_user();
    let cfg = format!(
        "listen: \"127.0.0.1:-1\"\nauthorization {{ users: [{{ nkey: {} }}] }}\n",
        user.public_key()
    );
    let server = Server::start(Options::from_text(&cfg).unwrap())
        .await
        .unwrap();
    let (mut c, info) = greet(&server).await;
    let sig = URL_SAFE_NO_PAD.encode(
        user.sign(info["nonce"].as_str().unwrap().as_bytes())
            .unwrap(),
    );
    let opts = json!({"verbose":false,"nkey":user.public_key(),"sig":sig});
    assert_eq!(handshake(&mut c, opts.clone()).await, "PONG");
    let (mut other, next) = greet(&server).await;
    assert_ne!(info["nonce"], next["nonce"]);
    assert_eq!(
        handshake(&mut other, opts).await,
        "-ERR 'Authorization Violation'"
    );
    server.shutdown().await.unwrap();
}
#[tokio::test]
async fn bcrypt_policy_reloads_revoke_live_sessions() {
    let hash = bcrypt::hash("temporary fixture", 4).unwrap();
    let cfg = format!(
        "listen: \"127.0.0.1:-1\"\nauthorization {{ user: alice, password: \"{hash}\" }}\n"
    );
    let server = Server::start(Options::from_text(&cfg).unwrap())
        .await
        .unwrap();
    let (mut c, _) = greet(&server).await;
    assert_eq!(
        handshake(
            &mut c,
            json!({"verbose":false,"user":"alice","pass":"temporary fixture"})
        )
        .await,
        "PONG"
    );
    server
        .reload(Options::localhost().token("replacement"))
        .unwrap();
    assert_eq!(receive(&mut c).await, "-ERR 'Authorization Violation'");
    let (mut d, _) = greet(&server).await;
    assert_eq!(
        handshake(&mut d, json!({"verbose":false,"auth_token":"replacement"})).await,
        "PONG"
    );
    server.shutdown().await.unwrap();
}
#[tokio::test]
async fn wildcard_delivery_denies_and_system_account_isolation() {
    let text="listen: \"127.0.0.1:-1\"\naccounts { A: {users: [{user: test, pass: a,permissions:{subscribe:{allow:[\">\"],deny:[\"private.>\"]}}}]} }\n";
    let server = Server::start(Options::from_text(text).unwrap())
        .await
        .unwrap();
    let (mut c, _) = greet(&server).await;
    assert_eq!(
        handshake(
            &mut c,
            json!({"verbose":false,"user":"test","pass":"a","headers":true,"no_responders":true})
        )
        .await,
        "PONG"
    );
    c.write_all(b"SUB > 1\r\nPUB private.a 1\r\nx\r\nPUB public.a 1\r\ny\r\nPING\r\n")
        .await
        .unwrap();
    for want in ["MSG public.a 1 1", "y", "PONG"] {
        assert_eq!(receive(&mut c).await, want)
    }
    c.write_all(b"UNSUB 1\r\nSUB reply 2\r\nPUB $SYS.REQ.SERVER.PING.VARZ reply 2\r\n{}\r\n")
        .await
        .unwrap();
    assert!(receive(&mut c).await.starts_with("HMSG reply 2 "));
    assert_eq!(receive(&mut c).await, "NATS/1.0 503");
    server.shutdown().await.unwrap();
}
#[test]
fn unsupported_identity_or_privilege_configuration_cannot_start() {
    for cfg in [
        "operator: account.jwt",
        "authorization {token: \"\"}",
        "authorization {users: [{user: alice,permissions:{publish:{unknown:true}}}]}",
        "accounts { A: { users: [{user: alice}] }, B:{users:[{user: alice}]}}",
        "accounts { A: { imports: [{service:{account: B, subject: request}}] }, B:{} }",
        "authorization { users: [{user: joe, pass: one, PASS: two}] }",
        "tls { verify_and_map: true }",
    ] {
        assert!(Options::from_text(cfg).is_err(), "{cfg}")
    }
}
