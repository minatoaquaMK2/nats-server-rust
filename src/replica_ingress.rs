// SPDX-License-Identifier: Apache-2.0
//! Opt-in, single-account embedded bridge. The backend must resolve only
//! committed operations. It has no access to the broker or client inbox.
use crate::{
    auth::DEFAULT_ACCOUNT, broker::Broker, proto::Publication, subject, Error, Options, Server,
    Shared,
};
use nats_rust_jetstream::replica::Command;
use serde_json::{json, Value};
use std::{future::Future, pin::Pin, sync::Arc};
use tokio::sync::{mpsc, Notify};

pub(crate) type Handler =
    Box<dyn Fn(Command) -> Pin<Box<dyn Future<Output = Result<Value, Value>> + Send>> + Send>;
pub(crate) struct Item {
    command: Command,
    kind: Option<&'static str>,
    target: Option<(u64, Arc<Notify>, String)>,
}
impl Server {
    /// Experimental loopback-only authenticated client listener. This is
    /// separate from ordinary server configuration and never opens a local
    /// JetStream store. Only the host supplies the committed apply function.
    pub async fn start_replica_ingress<F, Fut>(token: String, handler: F) -> Result<Self, Error>
    where
        F: Fn(Command) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Value, Value>> + Send + 'static,
    {
        Self::start_replica_ingress_at("127.0.0.1:0".parse().unwrap(), None, token, handler).await
    }

    /// Explicit bind variant for the optional fixed-membership host. No general
    /// Options injection: a local store or routes must not join this backend.
    pub async fn start_replica_ingress_at<F, Fut>(
        address: std::net::SocketAddr,
        name: Option<String>,
        token: String,
        handler: F,
    ) -> Result<Self, Error>
    where
        F: Fn(Command) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Value, Value>> + Send + 'static,
    {
        if !address.ip().is_loopback() {
            return Err("replica ingress requires loopback".into());
        }
        if token.is_empty() {
            return Err("replica ingress requires a token".into());
        }
        let mut opts = Options::localhost().listen(address).token(token);
        if let Some(name) = name {
            opts = opts.name(name);
        }
        Self::start_inner(opts, Some(Box::new(move |c| Box::pin(handler(c))))).await
    }
}

fn parse(p: &Publication) -> Option<(Command, Option<&'static str>)> {
    let subject = &p.subject;
    if subject.starts_with("events.") {
        return Some((
            Command::Publish {
                subject: subject.clone(),
                headers: p.headers.to_vec(),
                payload: p.payload.to_vec(),
            },
            None,
        ));
    }
    let name = |prefix| {
        subject
            .strip_prefix(prefix)
            .filter(|s| !s.is_empty() && !s.contains('.'))
            .map(str::to_owned)
    };
    if let Some(name) = name("$JS.API.STREAM.CREATE.") {
        let config = serde_json::from_slice(&p.payload).ok()?;
        return Some((Command::Create { name, config }, Some("stream_create")));
    }
    if let Some(name) = name("$JS.API.STREAM.INFO.") {
        if !p.payload.is_empty() && serde_json::from_slice::<Value>(&p.payload).ok()? != json!({}) {
            return None;
        }
        return Some((Command::Info { name }, Some("stream_info")));
    }
    let name = name("$JS.API.STREAM.MSG.GET.")?;
    let v: Value = serde_json::from_slice(&p.payload).ok()?;
    if v.as_object()?.len() != 1 {
        return None;
    }
    Some((
        Command::Get {
            name,
            sequence: v["seq"].as_u64()?,
        },
        Some("stream_msg_get"),
    ))
}

pub(crate) fn enqueue(b: &Broker, id: u64, account: &str, p: &Publication) -> bool {
    let Some(tx) = b.replica.as_ref() else {
        return false;
    };
    let Some(client) = b.clients.get(&id) else {
        return false;
    };
    if account != DEFAULT_ACCOUNT || !client.connected || client.identity.account != account {
        return false;
    }
    let Some((command, kind)) = parse(p) else {
        return false;
    };
    let target = p
        .reply
        .as_ref()
        .filter(|s| subject::valid(s, true))
        .map(|s| (id, client.stop.clone(), s.clone()));
    if tx
        .try_send(Item {
            command,
            kind,
            target,
        })
        .is_err()
    {
        client.err("Replica queue unavailable");
        return false;
    }
    true
}

pub(crate) async fn serve(mut rx: mpsc::Receiver<Item>, handler: Handler, state: Shared) {
    while let Some(item) = rx.recv().await {
        // No lock or broker-owned mutable reference across consensus.
        let result = handler(item.command).await;
        let Some((id, session, inbox)) = item.target else {
            continue;
        };
        let mut v = result.unwrap_or_else(|e| json!({"error":e}));
        if let Some(kind) = item.kind {
            v["type"] = json!(format!("io.nats.jetstream.api.v1.{kind}_response"));
        }
        let reply = Publication {
            subject: inbox,
            reply: None,
            headers: Default::default(),
            payload: v.to_string().into(),
        };
        let mut b = state.lock().unwrap();
        if b.clients.get(&id).is_some_and(|c| {
            c.connected && c.identity.account == DEFAULT_ACCOUNT && Arc::ptr_eq(&c.stop, &session)
        }) {
            b.reply_to_replica_client(id, &reply);
        }
    }
}
