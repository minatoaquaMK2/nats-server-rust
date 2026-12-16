//! Read-only subset of system request subjects. Authorization is based on the
//! authenticated connection, never on account names supplied in the body.
use crate::{broker::Broker, monitor, proto::Publication, VERSION};
use chrono::Utc;
use serde_json::{json, Value};
use std::collections::BTreeSet;
pub fn answer(b: &Broker, id: u64, p: &Publication) -> Option<Value> {
    let system = b.cfg.sys.as_ref()?;
    let client = b.clients.get(&id)?;
    let mut server = json!({"name":b.name,"host":b.cfg.host,"id":b.id,"ver":VERSION,"jetstream":b.cfg.jetstream,"flags":u8::from(b.cfg.jetstream),"seq":b.stats.in_msgs,"time":Utc::now()});
    if let Some(c) = &b.cfg.cluster {
        server["cluster"] = c.cluster_name.clone().into()
    }
    if p.subject == "$SYS.REQ.USER.INFO" {
        let mut data = json!({"user":client.identity.name,"account":client.identity.account});
        if let Some(rights) = client.identity.permissions.public() {
            data["permissions"] = rights;
        }
        return Some(json!({"server":server,"data":data}));
    }
    if client.identity.account != *system {
        return None;
    }
    let raw = p.subject.strip_prefix("$SYS.REQ.SERVER.")?;
    let (target, op) = raw.split_once('.').unwrap_or((raw, "STATSZ"));
    if target != "PING" && target != b.id {
        return None;
    }
    let options: Value = if p.payload.is_empty() {
        json!({})
    } else {
        match serde_json::from_slice::<Value>(&p.payload) {
            Ok(m) if m.is_object() => m,
            _ => {
                return Some(
                    json!({"server":server,"error":{"code":400,"description":"Invalid request"}}),
                )
            }
        }
    };
    let exact = options["exact_match"].as_bool().unwrap_or(false);
    for (key, value) in [
        ("server_name", &b.name),
        ("host", &b.cfg.host),
        (
            "cluster",
            b.cfg
                .cluster
                .as_ref()
                .map(|c| &c.cluster_name)
                .unwrap_or(&String::new()),
        ),
    ] {
        if let Some(pattern) = options[key].as_str().filter(|s| !s.is_empty()) {
            if exact && pattern != value || !exact && !value.contains(pattern) {
                return None;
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
        return Some(json!({"server":server,"statsz":stats}));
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
    let mut data = monitor::report(b, &path)?;
    if op == "HEALTHZ" {
        data["status_code"] = if data["status"] == "ok" {
            200.into()
        } else {
            503.into()
        };
    }
    Some(json!({"server":server,"data":data}))
}
