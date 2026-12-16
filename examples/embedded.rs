//! Start a loopback broker in this process, issue one binary publish and
//! confirm the delivered bytes and server-side counters before shutting down.
use nats_server_rust::{Error, Options, Server};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::timeout,
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let server = Server::start(Options::localhost().name("embedded-demo")).await?;
    timeout(Duration::from_secs(3), async {
        let mut socket = BufReader::new(TcpStream::connect(server.local_addr()).await?);
        let mut line = String::new();
        socket.read_line(&mut line).await?;
        assert!(line.starts_with("INFO "));
        socket.write_all(b"CONNECT {\"verbose\":false}\r\nSUB demo.* 1\r\nPUB demo.rust 4\r\n\0\xff\r\n\r\nPING\r\n").await?;
        let expected = b"MSG demo.rust 1 4\r\n\0\xff\r\n\r\nPONG\r\n";
        let mut actual = vec![0;expected.len()];
        socket.read_exact(&mut actual).await?;
        assert_eq!(actual, expected);
        let stats = server.report("/varz").unwrap();
        println!("{}: received {} message(s), delivered {} byte(s)", server.local_addr(), stats["in_msgs"], stats["out_bytes"]);
        Ok::<(), Error>(())
    }).await??;
    server.shutdown().await
}
