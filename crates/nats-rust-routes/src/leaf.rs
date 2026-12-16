//! Standalone leaf link. No account names appear in LS+/LS-/LMSG/HMSG;
//! the hub must confirm the bound account before a spoke advertises interest.
use crate::{bad, wire, Frame, Protocol, Reader, ServerConfig};
use serde_json::{json, Value};
use std::{io, net::SocketAddr};
use tokio::{io::AsyncWriteExt, net::tcp::OwnedWriteHalf};

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct LeafConfig {
    pub server_id: String,
    pub server_name: String,
    pub listen: Option<SocketAddr>,
    pub remotes: Vec<SocketAddr>,
    pub max_payload: usize,
}

pub(crate) fn validate(
    config: &ServerConfig,
    info: &Value,
    connect: bool,
) -> io::Result<(String, String)> {
    let id = info["server_id"].as_str().unwrap_or_default();
    let name = info[if connect { "name" } else { "server_name" }]
        .as_str()
        .unwrap_or_default();
    let proto = info[if connect { "protocol" } else { "proto" }]
        .as_u64()
        .unwrap_or_default();
    if !wire::token(id)
        || !wire::token(name)
        || id == config.server_id
        || name == config.server_name
        || proto < 2
        || info["headers"] != true
        || info
            .get("cluster")
            .is_some_and(|v| v.as_str().is_none_or(|s| s.contains(char::is_whitespace)))
    {
        return Err(bad("unsupported leaf identity or protocol"));
    }
    if [
        "user",
        "pass",
        "auth_token",
        "jwt",
        "sig",
        "nkey",
        "lang",
        "gateway",
        "tls_required",
        "tls_verify",
        "import",
        "export",
        "deny_pub",
        "isolate",
        "is_hub",
        "acc_is_sys",
        "jetstream",
        "route_account",
    ]
    .iter()
    .any(|f| wire::nonempty(info, f))
    {
        return Err(bad(
            "unsupported leaf authorization, transport, or topology",
        ));
    }
    if info
        .get("remote_account")
        .is_some_and(|value| value != "$G")
    {
        return Err(bad("only global-account leaf links are supported"));
    }
    if connect {
        if !matches!(
            info["compress_mode"].as_str(),
            None | Some("" | "off" | "not supported")
        ) {
            return Err(bad("unsupported leaf compression"));
        }
    } else if !wire::plain_offer(info) {
        return Err(bad("unknown leaf compression offer"));
    }
    Ok((id.into(), name.into()))
}

fn hub_info(config: &ServerConfig, cid: u64, confirmed: bool) -> Value {
    // As in upstream, auth_required here means the server requires CONNECT
    // even on a credential-free leaf listener. No authentication is claimed.
    let mut info = json!({
        "server_id":config.server_id,"server_name":config.server_name,
        "client_id":cid,"host":config.listen.ip().to_string(),"port":config.listen.port(),
        "max_payload":config.max_payload, "proto":2, "headers":true,"auth_required":true,
        "info_on_connect":true,"compression":"off","go":"rust",
        "version":env!("CARGO_PKG_VERSION"),"leafnode_urls":[config.listen.to_string()]
    });
    if confirmed {
        info["connect_info"] = true.into();
        info["remote_account"] = "$G".into();
    }
    info
}

pub(crate) async fn handshake(
    reader: &mut Reader,
    writer: &mut OwnedWriteHalf,
    config: &ServerConfig,
    dialed: bool,
) -> io::Result<(String, String)> {
    if dialed {
        // Do not synthesize or forward credentials. A Go leaf listener always
        // advertises auth_required, and confirms admission via connect_info.
        let Frame::Info(info) = wire::read(reader, 0, Protocol::Leaf).await? else {
            return Err(bad("leaf missing INFO"));
        };
        let original = validate(config, &info, false)?;
        if info["client_id"].as_u64().unwrap_or(0) == 0 || info["info_on_connect"] != true {
            return Err(bad("expected leaf listener"));
        }
        let connect = json!({
            "server_id":config.server_id,"name":config.server_name,"headers":true,
            "version":env!("CARGO_PKG_VERSION"), "protocol":2, "compress_mode":"off",
            "remote_account":"$G"
        });
        writer
            .write_all(format!("CONNECT {connect}\r\n").as_bytes())
            .await?;
        loop {
            match wire::read(reader, 0, Protocol::Leaf).await? {
                Frame::Info(confirmation) => {
                    let confirmed = validate(config, &confirmation, false)?;
                    if confirmation["connect_info"] != true
                        || confirmation["remote_account"] != "$G"
                        || confirmed != original
                    {
                        return Err(bad("missing or mismatched leaf account confirmation"));
                    }
                    return Ok(confirmed);
                }
                Frame::Ping => writer.write_all(b"PONG\r\n").await?,
                Frame::Ok => (),
                _ => return Err(bad("unexpected leaf account handshake")),
            }
        }
    }
    let cid = rand::random::<u64>().max(1);
    writer
        .write_all(format!("INFO {}\r\n", hub_info(config, cid, false)).as_bytes())
        .await?;
    let Frame::Connect(connect) = wire::read(reader, 0, Protocol::Leaf).await? else {
        return Err(bad("leaf missing CONNECT"));
    };
    let identity = validate(config, &connect, true)?;
    if connect["remote_account"] != "$G" {
        return Err(bad("leaf must bind to the global account"));
    }
    writer
        .write_all(format!("INFO {}\r\n", hub_info(config, cid, true)).as_bytes())
        .await?;
    Ok(identity)
}
