//! Pooled and unpooled NATS Route Protocol 2.
//! Native Rust implementation based on nats-io/nats-server v2.15.4 server/route.go.
use crate::{Protocol, Publication, ServerConfig};
use bytes::{Bytes, BytesMut};
use serde_json::{json, Value};
use std::{fmt::Write, io};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

const CONTROL_LIMIT: usize = 64 * 1024;

pub(crate) fn bad(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

pub(crate) fn token(s: &str) -> bool {
    !s.is_empty() && !s.bytes().any(|b| b.is_ascii_whitespace() || b == 0)
}

fn subject(s: &str, literal: bool) -> bool {
    let mut parts = s.split('.').peekable();
    while let Some(t) = parts.next() {
        if !token(t) || t == ">" && (literal || parts.peek().is_some()) || t == "*" && literal {
            return false;
        }
    }
    true
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Interest {
    pub(crate) account: String,
    pub(crate) filter: String,
    pub(crate) queue: Option<String>,
}

impl Interest {
    pub(crate) fn new(account: &str, filter: &str, queue: Option<&str>) -> io::Result<Self> {
        if !token(account)
            || !subject(filter, false)
            || queue.is_some_and(|q| !token(q))
            || account.len() + filter.len() + queue.map_or(0, str::len) + 32 > CONTROL_LIMIT
        {
            return Err(bad("invalid route subscription"));
        }
        Ok(Self {
            account: account.into(),
            filter: filter.into(),
            queue: queue.map(str::to_owned),
        })
    }

    pub(crate) fn matches(&self, account: &str, subject: &str) -> bool {
        if self.account != account {
            return false;
        }
        let mut tokens = subject.split('.');
        for part in self.filter.split('.') {
            let Some(actual) = tokens.next() else {
                return false;
            };
            if part == ">" {
                return true;
            }
            if part != "*" && part != actual {
                return false;
            }
        }
        tokens.next().is_none()
    }

    pub(crate) fn encode(&self, count: usize, protocol: Protocol, dedicated: bool) -> Bytes {
        let sign = if count == 0 { '-' } else { '+' };
        let mut line = match protocol {
            Protocol::Route if dedicated => format!("RS{sign} {}", self.filter),
            Protocol::Gateway | Protocol::Route => {
                format!("RS{sign} {} {}", self.account, self.filter)
            }
            Protocol::Leaf => format!("LS{sign} {}", self.filter),
        };
        if let Some(queue) = self.queue.as_deref() {
            let _ = write!(line, " {queue}");
            if count > 0 {
                let count = if protocol == Protocol::Gateway {
                    1
                } else {
                    count
                };
                let _ = write!(line, " {count}");
            }
        }
        line.push_str("\r\n");
        line.into()
    }
}

pub(crate) fn greeting(
    config: &ServerConfig,
    dialed: bool,
    client: Option<&str>,
    gossip: u8,
    dynamic: bool,
    advertise: bool,
    lane: &super::Lane,
) -> Bytes {
    let mut response = String::new();
    if dialed {
        let mut connect = json!({
            "echo":true,"verbose":false,"pedantic":false,"tls_required":false,
            "headers":true, "name":config.server_id, "cluster":config.cluster_name,
        });
        if dynamic {
            connect["cluster_dynamic"] = json!(true);
        }
        let _ = write!(response, "CONNECT {connect}\r\n");
    }
    // Do not advertise MsgTraceProto or leaf-node capabilities until supported.
    let mut info = json!({
        "server_id":config.server_id, "server_name":config.server_name,
        "host":config.listen.ip().to_string(), "port":config.listen.port(),
        "cluster":config.cluster_name, "headers":true, "max_payload":config.max_payload,
        "version":env!("CARGO_PKG_VERSION"), "go":"rust", "proto":2, "compression":"off"
    });
    if dynamic {
        info["cluster_dynamic"] = json!(true);
    }
    lane.add_info(&mut info);
    if advertise {
        info["ip"] = json!(format!("nats-route://{}/", config.listen));
    }
    if gossip != 0 {
        info["gossip_mode"] = json!(gossip);
    }
    if let Some(client) = client {
        info["connect_urls"] = json!([client]);
    }
    let _ = write!(response, "INFO {info}\r\n");
    response.into()
}

/// Only allow numeric loopback URLs through to local clients. Do not follow
/// or re-advertise external endpoints from peer-generated discovery messages.
pub(crate) fn client_urls(info: &Value) -> Vec<String> {
    info["connect_urls"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|url| url.as_str()?.parse::<std::net::SocketAddr>().ok())
        .filter(|addr| addr.ip().is_loopback() && addr.port() != 0)
        .map(|addr| addr.to_string())
        .collect()
}

pub(crate) fn nonempty(json: &Value, key: &str) -> bool {
    match json.get(key) {
        None | Some(Value::Null) => false,
        Some(Value::String(v)) => !v.is_empty(),
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64() != Some(0),
        Some(_) => true,
    }
}

pub(crate) fn validate_handshake(
    config: &ServerConfig,
    json: &Value,
    connect: bool,
) -> io::Result<String> {
    let id = json[if connect { "name" } else { "server_id" }]
        .as_str()
        .unwrap_or("");
    if !token(id)
        || id == config.server_id
        || json["cluster"] != config.cluster_name
        || json
            .get("cluster_dynamic")
            .is_some_and(|flag| !flag.is_boolean())
    {
        return Err(bad("bad route ID, self route, or mismatched cluster"));
    }
    if [
        "user",
        "pass",
        "auth_token",
        "auth_required",
        "tls_required",
        "tls_verify",
        "jwt",
        "sig",
        "nkey",
        "lang",
        "gateway",
        "gateway_url",
        "import",
        "export",
        "route_acc_add_reqid",
    ]
    .iter()
    .any(|f| nonempty(json, f))
    {
        return Err(bad("unsupported route capability or authentication"));
    }
    // Full lane negotiation is done on the route INFO, not CONNECT.
    if connect
        && ["route_pool_idx", "route_pool_size", "route_account"]
            .iter()
            .any(|k| nonempty(json, k))
    {
        return Err(bad("pool fields in route CONNECT"));
    }
    if json
        .get("route_pool_size")
        .is_some_and(|v| v.as_u64().is_none())
    {
        return Err(bad("invalid advertised route pool"));
    }
    // Compression is an offer, not an instruction. Our explicit "off" is
    // negotiated by Go before the first subscription; no S2 stream is used.
    if !connect
        && (json["proto"].as_u64().unwrap_or_default() < 2
            || json["server_name"] == config.server_name
            || json["server_name"].as_str().is_none_or(str::is_empty)
            || json["headers"] != true
            || !plain_offer(json))
    {
        return Err(bad("unsupported route protocol or duplicate name"));
    }
    Ok(id.to_owned())
}

pub(crate) fn plain_offer(json: &Value) -> bool {
    match json.get("compression") {
        None => true,
        Some(value) => matches!(
            value.as_str(),
            Some(
                "" | "off"
                    | "not supported"
                    | "accept"
                    | "s2_auto"
                    | "s2_uncompressed"
                    | "s2_fast"
                    | "s2_better"
                    | "s2_best"
            )
        ),
    }
}

pub(crate) enum Frame {
    Connect(Value),
    Info(Value),
    Interest(Interest, usize),
    Account(String, bool),
    Message(Publication),
    Ping,
    Pong,
    Ok,
}

pub(crate) async fn read<T: AsyncBufRead + Unpin>(
    reader: &mut T,
    limit: usize,
    protocol: Protocol,
) -> io::Result<Frame> {
    read_link(reader, limit, protocol, None).await
}

pub(crate) async fn read_link<T: AsyncBufRead + Unpin>(
    reader: &mut T,
    limit: usize,
    protocol: Protocol,
    dedicated: Option<&str>,
) -> io::Result<Frame> {
    let mut line = Vec::new();
    let len = reader
        .take(CONTROL_LIMIT as u64)
        .read_until(b'\n', &mut line)
        .await?;
    if len == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    let text = std::str::from_utf8(&line)
        .map_err(|_| bad("route control line not UTF-8"))?
        .strip_suffix("\r\n")
        .ok_or_else(|| bad("missing CRLF or route control line too long"))?;
    let (op, args) = text.split_once([' ', '\t']).unwrap_or((text, ""));
    let op = match (protocol, op) {
        (Protocol::Leaf, "LS+") => "RS+",
        (Protocol::Leaf, "LS-") => "RS-",
        (Protocol::Leaf, "LMSG") => "RMSG",
        (Protocol::Leaf, "RS+" | "RS-" | "RMSG") => {
            return Err(bad("route operation on leaf link"))
        }
        _ => op,
    };
    // Leaf payloads omit the account, which has already been negotiated.
    let arguments = || {
        let account = (protocol == Protocol::Leaf).then_some("$G").or(dedicated);
        account
            .into_iter()
            .chain(args.split_ascii_whitespace())
            .collect::<Vec<_>>()
    };
    match op {
        "INFO" => Ok(Frame::Info(serde_json::from_str(args)?)),
        "CONNECT" => Ok(Frame::Connect(serde_json::from_str(args)?)),
        "PING" if args.is_empty() => Ok(Frame::Ping),
        "PONG" if args.is_empty() => Ok(Frame::Pong),
        "+OK" if args.is_empty() => Ok(Frame::Ok),
        "A+" | "A-" if protocol == Protocol::Gateway && token(args) => {
            Ok(Frame::Account(args.into(), op == "A+"))
        }
        "RS+" | "RS-" => {
            let fields = arguments();
            let (interest, weight) = match (op, &fields[..]) {
                ("RS+", [a, s]) => (Interest::new(a, s, None)?, 1),
                ("RS-", [a, s]) => (Interest::new(a, s, None)?, 0),
                ("RS+", [a, s, q, n]) => {
                    let weight = n
                        .parse::<u32>()
                        .ok()
                        .filter(|v| *v > 0)
                        .ok_or_else(|| bad("invalid route queue weight"))?;
                    (Interest::new(a, s, Some(q))?, weight as usize)
                }
                ("RS-", [a, s, q]) => (Interest::new(a, s, Some(q))?, 0),
                _ => return Err(bad("invalid route interest")),
            };
            Ok(Frame::Interest(interest, weight))
        }
        "RMSG" | "HMSG" => {
            let mut fields = arguments();
            let mut size = || {
                fields
                    .pop()
                    .and_then(|n| n.parse::<usize>().ok())
                    .ok_or_else(|| bad("invalid route size"))
            };
            let total = size()?;
            let header_len = if op == "HMSG" { size()? } else { 0 };
            if total > limit || header_len > total || total > i32::MAX as usize {
                return Err(bad("invalid route payload size"));
            }
            let [account, subj, extra @ ..] = &fields[..] else {
                return Err(bad("missing account or subject"));
            };
            let (reply, queues): (Option<&str>, &[&str]) = match extra {
                [] => (None, &[]),
                [reply] => (Some(reply), &[]),
                ["+", reply, qs @ ..] if !qs.is_empty() => (Some(reply), qs),
                ["|", qs @ ..] if !qs.is_empty() => (None, qs),
                _ => return Err(bad("invalid route reply or queue list")),
            };
            if !token(account)
                || !subject(subj, true)
                || reply.is_some_and(|r| !subject(r, true))
                || queues.iter().any(|q| !token(q))
            {
                return Err(bad("invalid route fields"));
            }
            let mut bytes = vec![0; total + 2];
            reader.read_exact(&mut bytes).await?;
            if &bytes[total..] != b"\r\n" {
                return Err(bad("missing route body terminator"));
            }
            let body = Bytes::from(bytes);
            Ok(Frame::Message(Publication {
                account: (*account).into(),
                subject: (*subj).into(),
                reply: reply.map(str::to_owned),
                headers: body.slice(..header_len),
                payload: body.slice(header_len..total),
                queues: queues.iter().map(|s| (*s).to_owned()).collect(),
            }))
        }
        _ => Err(bad("unsupported route operation")),
    }
}

pub(crate) fn message(
    p: &Publication,
    queues: &[String],
    protocol: Protocol,
    dedicated: bool,
) -> io::Result<Bytes> {
    if !token(&p.account)
        || !subject(&p.subject, true)
        || p.reply.as_deref().is_some_and(|r| !subject(r, true))
        || queues.iter().any(|q| !token(q))
    {
        return Err(bad("invalid message fields"));
    }
    let op = match (protocol, p.headers.is_empty()) {
        (_, false) => "HMSG",
        (Protocol::Gateway | Protocol::Route, true) => "RMSG",
        (Protocol::Leaf, true) => "LMSG",
    };
    let mut msg = match protocol {
        Protocol::Route if dedicated => format!("{op} {}", p.subject),
        Protocol::Gateway | Protocol::Route => format!("{op} {} {}", p.account, p.subject),
        Protocol::Leaf if p.account == "$G" => format!("{op} {}", p.subject),
        Protocol::Leaf => return Err(bad("unbound leaf account")),
    };
    if !queues.is_empty() {
        msg.push_str(if p.reply.is_some() { " +" } else { " |" });
    }
    if let Some(reply) = &p.reply {
        let _ = write!(msg, " {reply}");
    }
    for q in queues {
        let _ = write!(msg, " {q}");
    }
    if !p.headers.is_empty() {
        let _ = write!(msg, " {}", p.headers.len());
    }
    let total = p.headers.len() + p.payload.len();
    let _ = write!(msg, " {total}\r\n");
    if msg.len() > CONTROL_LIMIT {
        return Err(bad("route message control line too long"));
    }
    let mut out = BytesMut::with_capacity(msg.len() + total + 2);
    out.extend_from_slice(msg.as_bytes());
    out.extend_from_slice(&p.headers);
    out.extend_from_slice(&p.payload);
    out.extend_from_slice(b"\r\n");
    Ok(out.freeze())
}
