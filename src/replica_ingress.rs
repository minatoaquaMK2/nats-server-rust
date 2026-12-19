// SPDX-License-Identifier: Apache-2.0
//! Single-account broker bridge. The backend must resolve only
//! committed operations. It has no access to the broker or client inbox.
use crate::{
    auth::DEFAULT_ACCOUNT, broker::Broker, proto::Publication, subject, Error, Options, Server,
    Shared,
};
use crate::{config::Config, fields::Res};
use nats_rust_jetstream::replica::{CatalogSubjects, Command, IngressReply};
use nats_rust_routes::{ControlChannel, ControlPins, RouteOptions};
use serde_json::{json, Value};
use std::{future::Future, pin::Pin, sync::Arc};
use tokio::sync::{mpsc, Notify};

pub(crate) type Handler =
    Box<dyn Fn(Command) -> Pin<Box<dyn Future<Output = IngressReply> + Send>> + Send>;
pub(crate) type KnownSubjects = tokio::sync::watch::Receiver<CatalogSubjects>;
pub(crate) enum Setup {
    Immediate {
        handler: Handler,
        catalog: bool,
        control: Option<Box<ControlSetup>>,
    },
    #[cfg(target_os = "linux")]
    Staged(Staging),
}

pub(crate) mod activation;
#[cfg(test)]
mod admission_tests;
mod consumer;
mod pulls;
#[cfg(target_os = "linux")]
pub(crate) mod staged;

pub(crate) struct Staging {
    pub id: String,
    pub client: std::net::TcpListener,
    pub handoff: tokio::sync::oneshot::Receiver<activation::Handoff>,
}

pub(crate) struct ControlSetup {
    pub pins: ControlPins,
    pub ready: tokio::sync::oneshot::Sender<ControlChannel>,
    pub listeners: Option<RoutedListeners>,
}

/// A single handoff of both sockets. The caller must retire all previous
/// accept loops and aliases before handing ownership to the server.
pub struct RoutedListeners {
    pub client: std::net::TcpListener,
    pub route: std::net::TcpListener,
}

/// A separate validated profile for the pinned Rust-only embedded host.
/// It cannot be converted into ordinary Options without an attached backend.
pub struct RoutedReplicaOptions(Config);
impl RoutedReplicaOptions {
    pub(crate) fn checked(cfg: Config) -> Self {
        Self(cfg)
    }

    /// Effective options only. The deployment layer cannot see client secrets
    /// and must never re-parse the config file after CLI validation.
    pub fn config_path(&self) -> Option<&std::path::Path> {
        self.0.config_file.as_deref().map(std::path::Path::new)
    }
    pub fn store_dir(&self) -> &std::path::Path {
        &self.0.store_dir
    }
    pub fn server_name(&self) -> &str {
        self.0.name.as_deref().expect("validated named member")
    }
    pub fn cluster(&self) -> &nats_rust_routes::ServerConfig {
        self.0
            .cluster
            .as_ref()
            .expect("validated route configuration")
    }
    pub fn client_addr(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::new(
            self.0.host.parse().expect("validated broker address"),
            self.0.port,
        )
    }

    /// Only for a deployment that requires every member to list *both*
    /// other members. Keep one permanent dialer for each validated pair.
    /// Partial or one-way route configurations must not use this method.
    pub fn with_full_mesh(mut self, pins: &ControlPins) -> Result<Self, Error> {
        activation::select_dialers(self.0.cluster.as_mut().expect("validated cluster"), pins)?;
        Ok(self)
    }

    /// Parse the very same map used by the host to bind its durable identity.
    /// Do not read a second copy of a potentially changed configuration.
    pub fn from_map(raw: &nats_conf::Map) -> Result<Self, Error> {
        let mut cfg = Config::from_map(raw)?;
        cfg.apply(&[])?;
        cfg.validate_routed_replica()?;
        crate::storage_guard::validate_replica(&cfg.store_dir)?;
        Ok(Self(cfg))
    }
}

pub(crate) fn validate_profile(cfg: &Config) -> Res<()> {
    #[cfg(all(feature = "local-enrollment", target_os = "linux"))]
    let private = cfg.private_routes.is_some();
    #[cfg(not(all(feature = "local-enrollment", target_os = "linux")))]
    let private = false;
    let unpooled = RouteOptions {
        no_advertise: true,
        ..Default::default()
    };
    if !cfg.jetstream
        || cfg.sys.as_deref() != Some("$SYS")
        || cfg
            .cluster
            .as_ref()
            .is_none_or(|c| c.cluster_name.is_empty() || c.listen.port() < 1024)
        || cfg.route_options != unpooled
        || !cfg.host.parse::<std::net::IpAddr>().is_ok_and(|ip| {
            if private {
                matches!(ip, std::net::IpAddr::V4(ip) if ip.is_private())
                    && cfg.cluster.as_ref().is_some_and(|c| c.listen.ip() == ip)
            } else {
                ip.is_loopback()
            }
        })
        || cfg.port == 0
        || cfg.name.as_ref().is_none_or(String::is_empty)
        || !cfg.store_dir.is_absolute()
        || cfg.accounts.len() != 2
        || cfg.accounts.iter().any(|(k, a)| {
            !matches!(k.as_str(), "$G" | "$SYS")
                || !a.mappings.is_empty()
                || !a.streams.is_empty()
                || !a.services.is_empty()
                || (k == "$SYS" && a.jetstream)
        })
        || cfg.default_js_domain.is_some()
        || cfg
            .auth
            .token
            .as_ref()
            .is_none_or(|t| t.len() < 24 || !t.bytes().all(|c| c.is_ascii_graphic()))
        || cfg.auth.anonymous.is_some()
        || cfg.monitor.is_some()
        || cfg.profile.is_some()
        || cfg.transports.ws.is_some()
        || cfg.transports.mqtt.is_some()
        || cfg.transports.tls.is_some() != private
    {
        if private {
            return Err("private R3 requires a named TLS broker with token auth, the default system account and two unpooled fixed routes".into());
        }
        return Err("routed replicas require a fixed authenticated loopback broker, default system account and explicit unpooled no-advertise routes".into());
    }
    Ok(())
}

/// An attached local route plane is independent of quorum. Only the
/// backend's current read barrier and committed operation authorize success.
pub(crate) enum Ingress {
    Waiting,
    Fixed {
        queue: mpsc::Sender<Item>,
        catalog: bool,
    },
    Enrolled {
        queue: mpsc::Sender<Item>,
        advertised: bool,
        known: KnownSubjects,
    },
}

impl Ingress {
    pub(crate) fn advertised(&self) -> bool {
        matches!(
            self,
            Self::Fixed { .. }
                | Self::Enrolled {
                    advertised: true,
                    ..
                }
        )
    }
}

pub(crate) struct Item {
    command: Command,
    kind: Option<&'static str>,
    target: Option<(u64, Arc<Notify>, String)>,
    unhandled_subject: Option<String>,
    wait: Option<pulls::Wait>,
    report_unavailable: bool,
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
        Self::start_inner(
            opts,
            Some(Setup::Immediate {
                handler: Box::new(move |c| {
                    let submitted = handler(c);
                    Box::pin(async move { IngressReply::Handled(submitted.await) })
                }),
                catalog: false,
                control: None,
            }),
        )
        .await
    }

    /// Attach an explicit consensus handler and receive the authenticated
    /// backend endpoint of the same Core route sockets. The host owns this
    /// endpoint until shutdown; unavailable peers never trigger a local apply.
    pub async fn start_routed_replica<F, Fut>(
        options: RoutedReplicaOptions,
        pins: ControlPins,
        handler: F,
    ) -> Result<(Self, ControlChannel), Error>
    where
        F: Fn(Command) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Value, Value>> + Send + 'static,
    {
        Self::start_routed_ingress(
            options,
            pins,
            None,
            false,
            Box::new(move |c| {
                let submitted = handler(c);
                Box::pin(async move { IngressReply::Handled(submitted.await) })
            }),
        )
        .await
    }

    /// Catalog replica may delegate unrelated publications to Core.
    /// An unresolved lookup is not evidence of absence. The callback sees no client identity or inbox.
    pub async fn start_routed_catalog_replica<F, Fut>(
        options: RoutedReplicaOptions,
        pins: ControlPins,
        handler: F,
    ) -> Result<(Self, ControlChannel), Error>
    where
        F: Fn(Command) -> Fut + Send + 'static,
        Fut: Future<Output = IngressReply> + Send + 'static,
    {
        Self::start_routed_ingress(
            options,
            pins,
            None,
            true,
            Box::new(move |c| Box::pin(handler(c))),
        )
        .await
    }

    /// Existing authenticated catalog profile, with both listeners already
    /// reserved. All ordinary configuration and pin checks are still required.
    pub async fn start_routed_catalog_prebound<F, Fut>(
        options: RoutedReplicaOptions,
        pins: ControlPins,
        listeners: RoutedListeners,
        handler: F,
    ) -> Result<(Self, ControlChannel), Error>
    where
        F: Fn(Command) -> Fut + Send + 'static,
        Fut: Future<Output = IngressReply> + Send + 'static,
    {
        Self::start_routed_ingress(
            options,
            pins,
            Some(listeners),
            true,
            Box::new(move |c| Box::pin(handler(c))),
        )
        .await
    }

    async fn start_routed_ingress(
        options: RoutedReplicaOptions,
        pins: ControlPins,
        listeners: Option<RoutedListeners>,
        catalog: bool,
        handler: Handler,
    ) -> Result<(Self, ControlChannel), Error> {
        let (ready, ch) = tokio::sync::oneshot::channel();
        let server = Self::start_inner(
            Options(options.0),
            Some(Setup::Immediate {
                handler,
                catalog,
                control: Some(Box::new(ControlSetup {
                    pins,
                    ready,
                    listeners,
                })),
            }),
        )
        .await?;
        Ok((server, ch.await?))
    }
}

fn parse(
    p: &Publication,
    catalog: bool,
    enrolled: bool,
) -> Option<(Command, Option<&'static str>)> {
    let subject = &p.subject;
    if if catalog {
        nats_rust_jetstream::replica::catalog_data_subject(subject)
    } else {
        subject.starts_with("events.")
    } {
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
    let empty = || {
        p.payload.is_empty() || serde_json::from_slice::<Value>(&p.payload).ok() == Some(json!({}))
    };
    if let Some(name) = name("$JS.API.STREAM.INFO.") {
        return empty().then_some((Command::Info { name }, Some("stream_info")));
    }
    if let Some(name) = name("$JS.API.STREAM.DELETE.") {
        return (enrolled && empty()).then_some((Command::Delete { name }, Some("stream_delete")));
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

fn unavailable() -> Value {
    json!({"code": 503, "err_code": 10008, "description": "replica backend unavailable"})
}

// A bare NATS request on an application subject is indistinguishable from
// a publish with a reply. Do not shadow an actual Core responder. Explicit
// JetStream expectations still require an error even with a Core subscriber.
fn needs_reply(p: &Publication, core_sent: bool) -> bool {
    !core_sent
        || p.subject.starts_with("$JS.API.")
        || p.headers.split(|&c| c == b'\n').skip(1).any(|line| {
            let Some(end) = line.iter().position(|&c| c == b':') else {
                return false;
            };
            let key = &line[..end];
            key.eq_ignore_ascii_case(b"Nats-Msg-Id")
                || key
                    .get(..14)
                    .is_some_and(|k| k.eq_ignore_ascii_case(b"Nats-Expected-"))
        })
}

fn reject_pending(b: &mut Broker, id: u64, p: &Publication, report: bool) -> bool {
    if consumer::binary_reply(&p.subject) {
        if let Some(inbox) = p.reply.as_ref().filter(|s| subject::valid(s, true)) {
            consumer::Frame::Status(inbox.clone(), "503 Service Unavailable").deliver(b, id);
        }
        return true;
    }
    let api = p.subject.starts_with("$JS.API.");
    if !api && (!report || !nats_rust_jetstream::replica::catalog_data_subject(&p.subject)) {
        return false;
    }
    if let Some(inbox) = p.reply.as_ref().filter(|s| subject::valid(s, true)) {
        let mut body = json!({"error": unavailable()});
        if api {
            let kind = match p.subject.as_str() {
                "$JS.API.INFO" => "account_info",
                s if s.starts_with("$JS.API.STREAM.CREATE.") => "stream_create",
                s if s.starts_with("$JS.API.STREAM.INFO.") => "stream_info",
                s if s.starts_with("$JS.API.STREAM.DELETE.") => "stream_delete",
                s if s.starts_with("$JS.API.CONSUMER.INFO.") => "consumer_info",
                s if s.starts_with("$JS.API.CONSUMER.DELETE.") => "consumer_delete",
                s if s.starts_with("$JS.API.CONSUMER.CREATE.")
                    || s.starts_with("$JS.API.CONSUMER.DURABLE.CREATE.") =>
                {
                    "consumer_create"
                }
                s if s.starts_with("$JS.API.STREAM.MSG.GET.") => "stream_msg_get",
                _ => "error",
            };
            body["type"] = json!(format!("io.nats.jetstream.api.v1.{kind}_response"));
        }
        b.reply_to_replica_client(
            id,
            &Publication {
                subject: inbox.clone(),
                reply: None,
                headers: Default::default(),
                payload: body.to_string().into(),
            },
            None,
        );
    }
    true
}

pub(crate) fn enqueue(
    b: &mut Broker,
    id: u64,
    account: &str,
    p: &Publication,
    core_sent: bool,
) -> bool {
    let Some(ingress) = &b.replica else {
        return false;
    };
    let Some(client) = b.clients.get(&id) else {
        return false;
    };
    if account != DEFAULT_ACCOUNT || !client.connected || client.identity.account != account {
        return false;
    }
    let (tx, catalog, known) = match ingress {
        Ingress::Waiting => return reject_pending(b, id, p, needs_reply(p, core_sent)),
        Ingress::Fixed { queue, catalog } => (queue, *catalog, None),
        Ingress::Enrolled { queue, known, .. } => (queue, true, Some(known)),
    };
    let parsed = parse(p, catalog, known.is_some())
        .map(|(command, kind)| (command, kind, None))
        .or_else(|| known.and_then(|watch| consumer::parse(p, watch)));
    let Some((command, kind, wait)) = parsed else {
        return known.is_some()
            && (p.subject.starts_with("$JS.API.") || consumer::binary_reply(&p.subject))
            && reject_pending(b, id, p, true);
    };
    let target = p
        .reply
        .as_ref()
        .filter(|s| subject::valid(s, true))
        .map(|s| (id, client.stop.clone(), s.clone()));
    if p.subject.starts_with("$JS.API.CONSUMER.MSG.NEXT.")
        && !target.as_ref().is_some_and(|(_, _, inbox)| {
            client
                .subs
                .values()
                .any(|s| subject::matches(&s.pattern, inbox))
        })
    {
        return true;
    }
    let candidate_data = catalog && matches!(command, Command::Publish { .. });
    // Resolve this before try_send. A saturated queue cannot consult its
    // worker, and broker dispatch must never await a Raft state machine.
    let report_unavailable = target.is_some()
        && known.is_some_and(|subjects| {
            if needs_reply(p, core_sent) {
                return true;
            }
            let snapshot = subjects.borrow().clone();
            snapshot.matches(&p.subject)
        });
    let unhandled_subject =
        (candidate_data && !core_sent && client.opts.no_responders).then(|| p.subject.clone());
    if tx
        .try_send(Item {
            command,
            kind,
            target,
            unhandled_subject,
            wait,
            report_unavailable,
        })
        .is_err()
    {
        if known.is_some() {
            return reject_pending(b, id, p, report_unavailable);
        }
        if candidate_data {
            // Neither a successful ACK nor a conclusive no-responders when
            // the catalog could not classify the publication.
            return true;
        }
        client.err("Replica queue unavailable");
        return false;
    }
    true
}

pub(crate) async fn serve(
    mut rx: mpsc::Receiver<Item>,
    handler: Handler,
    reject_batch: bool,
    state: Shared,
) {
    let mut reject = 0;
    let mut waiting = pulls::Waiters::default();
    loop {
        let item = if reject > 0 {
            rx.recv().await
        } else {
            waiting.next(&mut rx).await
        };
        let Some(mut item) = item else { break };
        let raw = consumer::Raw::of(&item.command);
        let mut result = if reject > 0 {
            reject -= 1;
            IngressReply::Unresolved
        } else {
            if matches!(raw, Some(consumer::Raw::Pull(_))) && !waiting.admit(&mut item, &state) {
                continue;
            }
            let result = if item.wait.is_some() {
                let mut result = handler(item.command.clone()).await;
                if let IngressReply::Handled(Err(e)) = &result {
                    if e["code"] == 404 && e["err_code"] == 10037 {
                        if let Some(created) = e["created"].as_u64() {
                            waiting.park(item, e, created);
                            continue;
                        }
                        // Without the original identity we cannot safely retry.
                        result = IngressReply::Unresolved;
                    }
                }
                result
            } else {
                handler(item.command).await
            };
            // A failed local quorum barrier also rejects its pending batch.
            // Do not serialize a full timeout per publish, or let requests
            // received during isolation wait for a future majority.
            if reject_batch && matches!(result, IngressReply::Unresolved) {
                reject = rx.len();
            }
            result
        };
        let Some((id, session, inbox)) = item.target else {
            continue;
        };
        let same_session = |b: &Broker| {
            b.clients.get(&id).is_some_and(|c| {
                c.connected
                    && c.identity.account == DEFAULT_ACCOUNT
                    && Arc::ptr_eq(&c.stop, &session)
            })
        };
        if let Some(raw) = raw {
            let frame = raw.encode(result, inbox);
            let mut b = state.lock().unwrap();
            if same_session(&b) {
                frame.deliver(&mut b, id);
            }
            continue;
        }
        if matches!(item.kind, Some("consumer_info" | "consumer_create")) {
            if let IngressReply::Handled(Ok(v)) = &mut result {
                v["num_waiting"] = json!(waiting.count(&state, v));
            }
        }
        // Encode the potentially large Get response outside the Core lock.
        let result = match result {
            IngressReply::Unresolved if item.report_unavailable => {
                IngressReply::Handled(Err(unavailable()))
            }
            other => other,
        };
        let payload = match result {
            IngressReply::Handled(result) => {
                let mut v = result.unwrap_or_else(|e| json!({"error":e}));
                if let Some(kind) = item.kind {
                    v["type"] = json!(format!("io.nats.jetstream.api.v1.{kind}_response"));
                }
                Some(v.to_string())
            }
            IngressReply::CoreOnly if item.unhandled_subject.is_some() => None,
            IngressReply::CoreOnly | IngressReply::Unresolved => continue,
        };
        let mut b = state.lock().unwrap();
        if !same_session(&b) {
            continue;
        }
        if let Some(payload) = payload {
            b.reply_to_replica_client(
                id,
                &Publication {
                    subject: inbox,
                    reply: None,
                    headers: Default::default(),
                    payload: payload.into(),
                },
                None,
            );
        } else if let Some(subject) = item.unhandled_subject {
            b.no_responders(id, &inbox, &subject);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn catalog_no_responders_requires_resolved_miss() {
        let addr = "127.0.0.1:4222".parse().unwrap();
        let (wire, mut replies) = mpsc::unbounded_channel();
        let mut c = crate::broker::Client::new(addr, addr, wire, 4096, false, false);
        c.connected = true;
        c.opts.no_responders = true;
        c.opts.verbose = false;
        c.opts.headers = true;
        let mut broker = Broker::new(Config::default(), "TEST".into()).unwrap();
        let (tx, rx) = mpsc::channel(4);
        broker.replica = Some(Ingress::Fixed {
            queue: tx,
            catalog: true,
        });
        broker.clients.insert(1, c);
        assert!(broker.handle(
            1,
            crate::proto::Command::Sub {
                pattern: "_INBOX.test".into(),
                queue: None,
                sid: "sub".into(),
            }
        ));
        let pub_to = |subject: &str, has_reply: bool| Publication {
            subject: subject.into(),
            reply: has_reply.then(|| "_INBOX.test".into()),
            headers: Default::default(),
            payload: Default::default(),
        };
        for (name, reply, core) in [
            ("lookup.unresolved", true, false),
            ("core.delivered", true, true),
            ("core.bare", false, false),
            ("lookup.absent", true, false),
        ] {
            assert!(enqueue(
                &mut broker,
                1,
                DEFAULT_ACCOUNT,
                &pub_to(name, reply),
                core
            ));
        }
        assert!(enqueue(
            &mut broker,
            1,
            DEFAULT_ACCOUNT,
            &pub_to("known.full", true),
            false
        ));
        assert!(replies.try_recv().is_err(), "enqueue fabricated a response");
        broker.replica.take();
        assert_eq!(rx.len(), 4);
        serve(
            rx,
            Box::new(|command| {
                Box::pin(async move {
                    match command {
                        Command::Publish { subject, .. } if subject == "lookup.unresolved" => {
                            IngressReply::Unresolved
                        }
                        Command::Publish { .. } => IngressReply::CoreOnly,
                        _ => panic!("unexpected API request"),
                    }
                })
            }),
            false,
            Arc::new(std::sync::Mutex::new(broker)),
        )
        .await;
        let reply = replies.try_recv().unwrap();
        let wire = std::str::from_utf8(&reply).unwrap();
        assert!(
            wire.contains("NATS/1.0 503") && wire.contains("Nats-Subject: lookup.absent"),
            "{wire}"
        );
        assert!(
            replies.try_recv().is_err(),
            "unexpected status shadowed Core or pending work"
        );
    }

    #[test]
    fn only_injected_routed_backend_accepts_restricted_profile() {
        let root = tempfile::tempdir().unwrap();
        let input = format!(
            r#"
            listen: "127.0.0.1:4123"
            server_name: "TestNode"
            authorization {{ token: "synthetic-local-token-not-a-secret" }}
            jetstream {{ store_dir: "{}" }}
            cluster {{
                name: "Triple"
                listen: "127.0.0.1:6123"
                routes: ["nats-route://127.0.0.1:6124", "nats-route://127.0.0.1:6125"]
                pool_size: -1
                no_advertise: true
                compression: off
            }}
        "#,
            root.path().display()
        );
        let parse = |s: &str| RoutedReplicaOptions::from_map(&nats_conf::parse(s).unwrap());
        assert!(Options::from_text(&input).is_err());
        assert!(parse(&input).is_ok());
        for bad in [
            input.replace("127.0.0.1:4123", "0.0.0.0:4123"),
            input.replace("no_advertise: true", "no_advertise: false"),
            input.replace("pool_size: -1", "pool_size: 3"),
            input.replace("synthetic-local-token-not-a-secret", "short"),
            format!("{input}\nno_system_account: true"),
            format!("{input}\nheaders: false"),
        ] {
            assert!(parse(&bad).is_err());
        }
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }
}
