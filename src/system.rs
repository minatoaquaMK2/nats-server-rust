//! System client lifecycle advisories and a read-only subset of system request subjects. Authorization is based on the
//! authenticated connection, never on account names supplied in the body.
use crate::{
    broker::{Broker, Client},
    monitor,
    proto::Publication,
    VERSION,
};
use chrono::Utc;
use serde_json::{json, Value};
use std::collections::BTreeSet;
/// The authenticated principal is the only source of account/user fields.
/// Never attach CONNECT or INFO directly: those can contain sensitive data.
pub fn lifecycle(b: &Broker, id: u64, c: &Client, closed: bool, seq: u64) -> Publication {
    use rand::{distributions::Alphanumeric, Rng};
    let now = Utc::now();
    let verb = if closed { "DISCONNECT" } else { "CONNECT" };
    let subject = format!("$SYS.ACCOUNT.{}.{verb}", c.identity.account);
    let client_type = if c.mqtt {
        "mqtt"
    } else if c.ws {
        "websocket"
    } else {
        "nats"
    };
    let event_id: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(22)
        .map(char::from)
        .collect();
    let mut event = json!({
        "type":format!("io.nats.server.advisory.v1.client_{}",verb.to_ascii_lowercase()),
        "id":event_id,"timestamp":now,
        "server":{"name":b.name,"host":b.cfg.host,"id":b.id,"ver":VERSION,
            "jetstream":b.cfg.jetstream,"flags":u8::from(b.cfg.jetstream),"seq":seq,"time":now},
        "client":{"start":c.start,"host":c.peer.ip().to_string(),"id":id,"acc":c.identity.account,
                  "kind":"Client","client_type":client_type}
    });
    b.cfg.properties.annotate(&mut event["server"]);
    if let Some(cluster) = b.cluster_name() {
        event["server"]["cluster"] = cluster.into();
    }
    for (key, value) in [
        ("user", &c.identity.name),
        ("name", &c.opts.name),
        ("lang", &c.opts.lang),
        ("ver", &c.opts.version),
    ] {
        if !value.is_empty() {
            event["client"][key] = json!(value);
        }
    }
    if c.identity.account != "$G" {
        event["client"]["name_tag"] = json!(c.identity.account);
    }
    if c.mqtt && !c.opts.name.is_empty() {
        event["client"]["mqtt_id"] = json!(c.opts.name);
    }
    if closed {
        if !c.rtt.is_zero() {
            event["client"]["rtt"] = json!(c.rtt.as_nanos() as u64);
        }
        event["client"]["stop"] = json!(now);
        event["sent"] = json!({"msgs":c.stats.in_msgs,"bytes":c.stats.in_bytes});
        event["received"] = json!({"msgs":c.stats.out_msgs,"bytes":c.stats.out_bytes});
        event["reason"] = json!(c.closed_reason());
    }
    Publication {
        subject,
        reply: None,
        headers: Default::default(),
        payload: event.to_string().into(),
    }
}
/// The account-local system services mirror upstream registerSystemImports.
/// The account id comes only from the authenticated connection. In particular,
/// a server-wide CONNZ in a non-system account is a local account import.
#[derive(Clone, Copy)]
pub enum LocalService {
    User,
    Connections,
    ServerConnections,
    AccountStats,
}
impl LocalService {
    pub fn local(self) -> &'static str {
        match self {
            Self::User => "$SYS.REQ.USER.INFO",
            Self::Connections => "$SYS.REQ.ACCOUNT.PING.CONNZ",
            Self::ServerConnections => "$SYS.REQ.SERVER.PING.CONNZ",
            Self::AccountStats => "$SYS.REQ.ACCOUNT.PING.STATZ",
        }
    }
    pub fn remote(self, account: &str) -> String {
        match self {
            Self::User => format!("$SYS.REQ.USER.{account}.INFO"),
            Self::Connections | Self::ServerConnections => {
                format!("$SYS.REQ.ACCOUNT.{account}.CONNZ")
            }
            Self::AccountStats => format!("$SYS.REQ.ACCOUNT.{account}.STATZ"),
        }
    }
}
pub fn imports<'a>(b: &'a Broker, account: &'a str) -> impl Iterator<Item = LocalService> + 'a {
    use LocalService::*;
    [User, Connections, ServerConnections, AccountStats]
        .into_iter()
        .filter(move |service| {
            b.cfg.sys.as_ref().is_some_and(|sys| {
                (sys != account || matches!(service, User))
                    && b.cfg.accounts.get(account).is_some_and(|a| {
                        !a.services
                            .iter()
                            .any(|s| s.account == *sys && s.source == service.local())
                    })
            })
        })
}

pub enum Answer {
    Emit(Value),
    Filtered,
}
pub fn answer(b: &Broker, id: u64, p: &Publication) -> Option<Answer> {
    use Answer::*;
    let system = b.cfg.sys.as_ref()?;
    let client = b.clients.get(&id)?;
    let mut server = json!({"name":b.name,"host":b.cfg.host,"id":b.id,"ver":VERSION,"jetstream":b.cfg.jetstream,"flags":u8::from(b.cfg.jetstream),"seq":b.stats.in_msgs,"time":Utc::now()});
    b.cfg.properties.annotate(&mut server);
    let cluster_name = b.cluster_name();
    if let Some(c) = &cluster_name {
        server["cluster"] = c.clone().into()
    }
    let account = &client.identity.account;
    let service = imports(b, account).find(|s| s.local() == p.subject);
    if matches!(service, Some(LocalService::User)) {
        let mut data = json!({"user":client.identity.name,"account":client.identity.account});
        if let Some(rights) = client.identity.permissions.public() {
            data["permissions"] = rights;
        }
        return Some(Emit(json!({"server":server,"data":data})));
    }
    let (op, scope) = match service {
        Some(LocalService::Connections | LocalService::ServerConnections) => {
            ("CONNZ", Some(account.as_str()))
        }
        Some(LocalService::AccountStats) => ("ACCSTATZ", Some(account.as_str())),
        _ if account == system => {
            let raw = p.subject.strip_prefix("$SYS.REQ.SERVER.")?;
            let (target, op) = raw.split_once('.').unwrap_or((raw, "STATSZ"));
            if target != "PING" && target != b.id {
                return None;
            }
            (op, None)
        }
        _ => return None,
    };
    if !matches!(
        op,
        "STATSZ"
            | "HEALTHZ"
            | "VARZ"
            | "CONNZ"
            | "SUBSZ"
            | "ROUTEZ"
            | "GATEWAYZ"
            | "LEAFZ"
            | "ACCOUNTZ"
            | "ACCSTATZ"
            | "JSZ"
    ) {
        return None;
    }
    let invalid = |reason: &str| {
        Some(Emit(
            json!({"server":server,"error":{"code":400,"description":reason}}),
        ))
    };
    let options: Value = if p.payload.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice::<Value>(&p.payload) {
            Ok(m) if m.is_object() => m,
            Ok(Value::Null) => json!({}),
            _ => return invalid("Invalid request"),
        }
    };
    if ["server_name", "host", "cluster"]
        .iter()
        .any(|key| !options[*key].is_null() && !options[*key].is_string())
        || (!options["exact_match"].is_null() && !options["exact_match"].is_boolean())
    {
        return invalid("Invalid server filter");
    }
    match b.cfg.properties.includes(&options) {
        Err(reason) => return invalid(reason),
        Ok(false) => return Some(Filtered),
        Ok(true) => {}
    }
    let exact = options["exact_match"].as_bool().unwrap_or(false);
    for (key, value) in [
        ("server_name", &b.name),
        ("host", &b.cfg.host),
        ("cluster", cluster_name.as_ref().unwrap_or(&String::new())),
    ] {
        if let Some(pattern) = options[key].as_str().filter(|s| !s.is_empty()) {
            if exact && pattern != value || !exact && !value.contains(pattern) {
                return Some(Filtered);
            }
        }
    }
    if op == "STATSZ" {
        let accounts = b
            .clients
            .values()
            .map(|c| &c.identity.account)
            .collect::<BTreeSet<_>>()
            .len();
        let routes = b
            .routes
            .as_ref()
            .filter(|r| !r.is_leaf() && !r.is_gateway())
            .map_or(0, |r| r.count());
        let stats = json!({"start":b.start,"connections":b.clients.len(),"total_connections":b.total,"active_accounts":accounts,
            "active_servers":routes+1,"subscriptions":b.clients.values().map(|c|c.sub_count()).sum::<usize>(),
            "sent":{"msgs":b.stats.out_msgs,"bytes":b.stats.out_bytes},"received":{"msgs":b.stats.in_msgs,"bytes":b.stats.in_bytes},
            "slow_consumers":b.slow,"cores":std::thread::available_parallelism().map(|n|n.get()).unwrap_or(1)});
        return Some(Emit(json!({"server":server,"statsz":stats})));
    }
    let mut path = match op {
        "HEALTHZ" | "VARZ" | "CONNZ" | "SUBSZ" | "ROUTEZ" | "GATEWAYZ" | "LEAFZ" | "ACCOUNTZ"
        | "ACCSTATZ" | "JSZ" => format!("/{}?", op.to_ascii_lowercase()),
        _ => return None,
    };
    for (opt, key) in [
        ("subscriptions", "subs"),
        ("auth", "auth"),
        ("limit", "limit"),
        ("offset", "offset"),
        ("cid", "cid"),
        ("accounts", "accounts"),
        ("streams", "streams"),
        ("consumers", "consumers"),
    ] {
        if let Some(v) = options.get(opt).filter(|v| v.is_boolean() || v.is_u64()) {
            path.push_str(&format!("{key}={v}&"))
        }
    }
    let mut data = monitor::report_scoped(b, &path, scope)?;
    if op == "HEALTHZ" {
        data["status_code"] = if data["status"] == "ok" {
            200.into()
        } else {
            503.into()
        };
    }
    Some(Emit(json!({"server":server,"data":data})))
}

#[cfg(test)]
mod statsz_tests;
