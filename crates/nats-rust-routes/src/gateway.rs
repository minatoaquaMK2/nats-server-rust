//! Standalone peer-pair implementation of the NATS gateway protocol.
//! Traffic uses two distinct connections: subscriptions on the accepted
//! direction, publications on the dialed direction.
use crate::{bad, wire, Frame, Protocol, Reader, ServerConfig};
use bytes::Bytes;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{io, net::SocketAddr, time::Duration};
use tokio::{io::AsyncWriteExt, net::tcp::OwnedWriteHalf};

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct GatewayConfig {
    pub server_id: String,
    pub server_name: String,
    pub name: String,
    pub listen: SocketAddr,
    pub remote: Option<(String, SocketAddr)>,
    pub max_payload: usize,
}

pub(crate) const REPLY_WINDOW: Duration = Duration::from_secs(2);

fn hash(value: &str) -> String {
    const BASE62: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    Sha256::digest(value.as_bytes())
        .iter()
        .take(6)
        .map(|b| BASE62[*b as usize % BASE62.len()] as char)
        .collect()
}
pub(crate) fn prefix(gateway: &str, id: &str) -> String {
    format!("_GR_.{}.{}.", hash(gateway), hash(id))
}

pub(crate) fn command(config: &ServerConfig, cmd: u8) -> Bytes {
    // The gateway_cmd_payload for account $G is standard base64 "JEc=".
    let info =
        json!({"gateway":config.cluster_name,"gateway_cmd":cmd,"gateway_cmd_payload":"JEc="});
    format!("INFO {info}\r\n").into()
}

fn greeting(config: &ServerConfig) -> Value {
    json!({"server_id":config.server_id,"server_name":config.server_name,"proto":2,
           "version":env!("CARGO_PKG_VERSION"),"go":"rust","headers":true,
           "gateway":config.cluster_name,"host":config.listen.ip().to_string(),"port":config.listen.port(),
           "max_payload":config.max_payload,"gateway_url":config.listen.to_string(),
           "gateway_urls":[config.listen.to_string()],"gateway_nrp":true,"gateway_iom":true})
}

fn common(config: &ServerConfig, v: &Value) -> io::Result<()> {
    let name = v["gateway"].as_str().unwrap_or_default();
    if !wire::token(name)
        || name == config.cluster_name
        || [
            "tls_required",
            "tls_verify",
            "auth_required",
            "auth_token",
            "jwt",
            "sig",
            "nkey",
            "user",
            "pass",
            "lang",
            "route_pool_size",
            "route_account",
            "import",
            "export",
            "jetstream",
        ]
        .iter()
        .any(|f| wire::nonempty(v, f))
    {
        return Err(bad("unsupported gateway identity or transport options"));
    }
    Ok(())
}

pub(crate) struct Handshake {
    pub id: String,
    pub name: String,
    pub gateway: String,
    pub endpoint: SocketAddr,
}

fn identity(
    config: &ServerConfig,
    v: &Value,
    expected: Option<&str>,
    source: SocketAddr,
) -> io::Result<Handshake> {
    common(config, v)?;
    let gateway = v["gateway"].as_str().unwrap_or_default();
    let id = v["server_id"].as_str().unwrap_or_default();
    let name = v["server_name"].as_str().unwrap_or_default();
    if expected.is_some_and(|exp| gateway != exp)
        || !wire::token(id)
        || id == config.server_id
        || !wire::token(name)
        || name == config.server_name
        || v["headers"] != true
        || v["gateway_iom"] != true
        || v["gateway_nrp"] != true
        || v["proto"].as_u64().unwrap_or_default() < 2
    {
        return Err(bad("wrong gateway or unsupported protocol"));
    }
    // A reciprocal connection can only address the same loopback peer, never
    // DNS, alternate hosts, third-party gateway gossip or privileged ports.
    let endpoint = v["gateway_url"]
        .as_str()
        .and_then(|s| s.parse::<SocketAddr>().ok())
        .ok_or_else(|| bad("missing gateway endpoint"))?;
    if !endpoint.ip().is_loopback()
        || endpoint.ip() != source.ip()
        || endpoint.port() < 1024
        || endpoint == config.listen
        || v["host"] != endpoint.ip().to_string()
        || v["port"] != endpoint.port()
        || v["gateway_urls"] != json!([endpoint.to_string()])
    {
        return Err(bad("unsupported gateway advertisement"));
    }
    Ok(Handshake {
        id: id.into(),
        name: name.into(),
        gateway: gateway.into(),
        endpoint,
    })
}

pub(crate) async fn handshake(
    reader: &mut Reader,
    writer: &mut OwnedWriteHalf,
    config: &ServerConfig,
    dialed: bool,
    source: SocketAddr,
    expected: Option<&str>,
    required_id: Option<&str>,
) -> io::Result<Handshake> {
    let our_info = greeting(config);
    if dialed {
        // Always verify the remote greeting before writing the CONNECT.
        let Frame::Info(v) = wire::read(reader, 0, Protocol::Gateway).await? else {
            return Err(bad("gateway missing INFO"));
        };
        let peer = identity(config, &v, expected, source)?;
        if peer.endpoint != source || required_id.is_some_and(|id| peer.id != id) {
            return Err(bad("gateway endpoint or identity mismatch"));
        }
        let request = json!({"name":config.server_id,"gateway":config.cluster_name,"verbose":false,
                            "pedantic":false,"echo":false,"tls_required":false});
        writer
            .write_all(format!("CONNECT {request}\r\nINFO {our_info}\r\n").as_bytes())
            .await?;
        return Ok(peer);
    }
    writer
        .write_all(format!("INFO {our_info}\r\n").as_bytes())
        .await?;
    let Frame::Connect(connect) = wire::read(reader, 0, Protocol::Gateway).await? else {
        return Err(bad("gateway missing CONNECT"));
    };
    common(config, &connect)?;
    let Frame::Info(v) = wire::read(reader, 0, Protocol::Gateway).await? else {
        return Err(bad("gateway missing peer INFO"));
    };
    let peer = identity(config, &v, expected, source)?;
    if connect["gateway"] != peer.gateway
        || connect["name"] != peer.id
        || (!config.seeds.is_empty() && !config.seeds.contains(&peer.endpoint))
    {
        return Err(bad("gateway CONNECT and INFO disagree"));
    }
    Ok(peer)
}

pub(crate) fn update(v: &Value, gateway: &str) -> io::Result<()> {
    match v["gateway_cmd"].as_u64().unwrap_or(0) {
        // Do not follow third-party gateway gossip.
        1 => Ok(()),
        0 | 2 | 3 if v["gateway"] == gateway => Ok(()),
        _ => Err(bad("unsupported gateway INFO update")),
    }
}
pub(crate) fn reserved(subject: &str) -> bool {
    subject.starts_with("_GR_.") || subject.starts_with("$GR.")
}
