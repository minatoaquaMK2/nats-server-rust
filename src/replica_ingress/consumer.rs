// SPDX-License-Identifier: Apache-2.0
//! Per-stream catalog pull durables. Client identity, interest and reply inbox
//! remain at this broker. The replicated command contains none of them.
use super::*;
use nats_rust_jetstream::replica::{ack_target, ConsumerOp, Delivery};
use serde::Deserialize;

const NEXT: &str = "$JS.API.CONSUMER.MSG.NEXT.";
const ACK: &str = "$JS.ACK.";

pub(super) fn binary_reply(subject: &str) -> bool {
    subject.starts_with(NEXT) || subject.starts_with(ACK)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    stream_name: String,
    config: Value,
    #[serde(default)]
    action: String,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Next {
    batch: Option<u64>,
    expires: Option<u64>,
    no_wait: Option<bool>,
}

fn parse_next(bytes: &[u8]) -> Option<Next> {
    if bytes.is_empty() || bytes == b"1" {
        return Some(Next::default());
    }
    let request: Next = serde_json::from_slice(bytes).ok()?;
    (request.batch.unwrap_or(1) == 1 && request.expires.unwrap_or(0) <= pulls::MAX_EXPIRES_NS)
        .then_some(request)
}

pub(super) type Parsed = (Command, Option<&'static str>, Option<pulls::Wait>);

pub(super) fn parse(p: &Publication, known: &KnownSubjects) -> Option<Parsed> {
    let mut wait = None;
    let (stream, name, op, kind) = if p.subject.starts_with(ACK) {
        if !matches!(p.payload.as_ref(), b"" | b"+ACK" | b"+OK") {
            return None;
        }
        let (stream, name) = ack_target(&p.subject)?;
        (
            stream,
            name,
            ConsumerOp::Ack {
                token: p.subject.clone(),
            },
            None,
        )
    } else if let Some(pair) = p.subject.strip_prefix(NEXT) {
        let (stream, name) = pair.split_once('.')?;
        let req = parse_next(&p.payload)?;
        match req.expires.unwrap_or(0) {
            0 if req.no_wait == Some(true) => {}
            0 => wait = Some(pulls::Wait::new(known, pulls::MAX_EXPIRES_NS)),
            ns => wait = Some(pulls::Wait::new(known, ns)),
        }
        (stream, name, ConsumerOp::Pull, None)
    } else if let Some((pair, op, kind)) = p
        .subject
        .strip_prefix("$JS.API.CONSUMER.INFO.")
        .map(|pair| (pair, ConsumerOp::Info, "consumer_info"))
        .or_else(|| {
            p.subject
                .strip_prefix("$JS.API.CONSUMER.DELETE.")
                .map(|pair| (pair, ConsumerOp::Delete, "consumer_delete"))
        })
    {
        let (stream, name) = pair.split_once('.')?;
        if !p.payload.is_empty() && serde_json::from_slice::<Value>(&p.payload).ok()? != json!({}) {
            return None;
        }
        (stream, name, op, Some(kind))
    } else {
        let modern = p.subject.strip_prefix("$JS.API.CONSUMER.CREATE.");
        let tail = modern.or_else(|| p.subject.strip_prefix("$JS.API.CONSUMER.DURABLE.CREATE."))?;
        let (stream, rest) = tail.split_once('.')?;
        let req: Create = serde_json::from_slice(&p.payload).ok()?;
        let name = if let Some((name, filter)) = rest.split_once('.') {
            if modern.is_none() || filter.is_empty() || req.config["filter_subject"] != filter {
                return None;
            }
            name
        } else {
            rest
        };
        if req.stream_name != stream
            || req.config["durable_name"] != name
            || !matches!(req.action.as_str(), "" | "create")
        {
            return None;
        }
        (
            stream,
            name,
            ConsumerOp::CreateRequest { config: req.config },
            Some("consumer_create"),
        )
    };
    if [stream, name]
        .iter()
        .any(|s| s.is_empty() || s.len() > 255 || s.contains(['.', '*', '>']))
    {
        return None;
    }
    Some((
        Command::Consumer {
            stream: stream.to_owned(),
            name: name.to_owned(),
            op,
        },
        kind,
        wait,
    ))
}

pub(super) enum Raw {
    Ack,
    Pull((String, String)),
}

impl Raw {
    pub(super) fn of(cmd: &Command) -> Option<Self> {
        let Command::Consumer { stream, name, op } = cmd else {
            return None;
        };
        match op {
            ConsumerOp::Ack { .. } => Some(Self::Ack),
            ConsumerOp::Pull | ConsumerOp::ResumePull { .. } => {
                Some(Self::Pull((stream.clone(), name.clone())))
            }
            _ => None,
        }
    }

    pub(super) fn encode(self, result: IngressReply, inbox: String) -> Frame {
        match (self, result) {
            (Self::Ack, IngressReply::Handled(Ok(v))) if v == json!({"acknowledged":true}) => {
                Frame::Message(
                    Publication {
                        subject: inbox,
                        reply: None,
                        headers: Default::default(),
                        payload: Default::default(),
                    },
                    None,
                )
            }
            (Self::Pull((stream, name)), IngressReply::Handled(Ok(v))) => {
                if let Ok(d) = serde_json::from_value::<Delivery>(v) {
                    if ack_target(&d.reply) == Some((stream.as_str(), name.as_str()))
                        && subject::valid(&d.reply, true)
                        && nats_rust_jetstream::replica::catalog_data_subject(&d.subject)
                    {
                        return Frame::Message(
                            Publication {
                                subject: inbox,
                                reply: Some(d.reply),
                                headers: d.headers.into(),
                                payload: d.data.into(),
                            },
                            Some(d.subject),
                        );
                    }
                }
                Frame::Status(inbox, "503 Service Unavailable")
            }
            (Self::Pull(_), IngressReply::Handled(Err(e))) if e["err_code"] == 10037 => {
                Frame::Status(inbox, "404 No Messages")
            }
            (Self::Pull(_), IngressReply::Handled(Err(e))) if e["code"] == 404 => {
                Frame::Status(inbox, "409 Consumer Deleted")
            }
            _ => Frame::Status(inbox, "503 Service Unavailable"),
        }
    }
}

pub(super) enum Frame {
    Message(Publication, Option<String>),
    Status(String, &'static str),
}

impl Frame {
    pub(super) fn deliver(self, b: &mut Broker, id: u64) {
        match self {
            Self::Message(msg, original) => {
                b.reply_to_replica_client(id, &msg, original.as_deref());
            }
            Self::Status(inbox, status) => {
                // Dropping the status header would turn a failed ACK into
                // an empty success for a client without header support.
                if b.clients[&id].opts.headers {
                    b.reply_to_replica_client(
                        id,
                        &Publication {
                            subject: inbox,
                            reply: None,
                            headers: format!("NATS/1.0 {status}\r\n\r\n").into(),
                            payload: Default::default(),
                        },
                        None,
                    );
                }
            }
        }
    }
}
