//! Read-only monitoring endpoints. Only data already visible to the monitor
//! is rendered: no options object, credentials, or message payloads.
use crate::{broker::Subscription, subject, Broker, Shared};
use chrono::{DateTime, Utc};
use nats_rust_transports::BoxIo;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::atomic::Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{timeout, Duration},
};
pub async fn run(listener: TcpListener, s: Shared) {
    let mut tasks = tokio::task::JoinSet::new();
    while let Ok((stream, _)) = listener.accept().await {
        while tasks.try_join_next().is_some() {}
        let s = s.clone();
        tasks.spawn(async move {
            let _ = timeout(Duration::from_secs(5), async move {
                let cfg = s.lock().unwrap().cfg.clone();
                let socket: BoxIo = if cfg.https {
                    let Some(tls) = &cfg.transports.tls else {
                        return Ok(());
                    };
                    tls.wrap(stream).await?
                } else {
                    Box::new(stream)
                };
                serve(socket, s).await
            })
            .await;
        });
    }
}
pub fn uptime(duration: chrono::Duration) -> String {
    let mut seconds = duration.num_seconds().max(0);
    let mut text = String::new();
    for (unit, size) in [
        ("y", 31536000),
        ("d", 86400),
        ("h", 3600),
        ("m", 60),
        ("s", 1),
    ] {
        if seconds >= size || !text.is_empty() || size == 1 {
            text.push_str(&format!("{}{unit}", seconds / size));
            seconds %= size
        }
    }
    text
}
fn sub_row(cid: u64, acct: Option<&str>, sid: &str, sub: &Subscription) -> Value {
    let mut v = json!({"subject":sub.pattern,"sid":sid,"msgs":sub.delivered,"cid":cid});
    if let Some(account) = acct {
        v["account"] = json!(account);
        v["account_tag"] = json!(account);
    }
    if let Some(ref q) = sub.queue {
        v["qgroup"] = q.clone().into()
    }
    if sub.max > 0 {
        v["max"] = sub.max.into()
    }
    v
}
fn decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(s) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(n) = u8::from_str_radix(s, 16) {
                    out.push(n);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1
    }
    String::from_utf8_lossy(&out).into_owned()
}
fn format_rtt(value: Duration) -> String {
    match value.as_nanos() {
        0 => "0s".to_owned(),
        1_000..=999_999 => format!("{}µs", value.as_micros()),
        _ => format!("{value:?}"),
    }
}

fn ipqueues(b: &Broker, all: bool, filter: &str) -> Value {
    // SendQ represents our actual broker-to-client frame channels. The
    // upstream JS-specific queues do not exist in this implementation.
    let mut report = json!({});
    if "SendQ".contains(filter) {
        let (pending, writing) = b
            .clients
            .values()
            .map(|c| c.send_queue.snapshot())
            .fold((0usize, 0usize), |(p, w), (q, i)| {
                (p.saturating_add(q), w.saturating_add(i))
            });
        if all || pending > 0 || writing > 0 {
            report["SendQ"] = json!({"pending":pending});
            if writing > 0 {
                report["SendQ"]["in_progress"] = json!(writing);
            }
        }
    }
    report
}

fn parse_bool(s: &str) -> Result<bool, String> {
    match s {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "" | "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err(format!(
            "Error decoding boolean for 'all': strconv.ParseBool: parsing {s:?}: invalid syntax\n"
        )),
    }
}
pub fn connection(cid: u64, c: &crate::broker::Client, now: DateTime<Utc>) -> Value {
    json!({"cid":cid,"name":c.opts.name,"lang":c.opts.lang,"version":c.opts.version,"kind":"Client","type":if c.mqtt{"mqtt"}else if c.ws{"websocket"}else{"nats"},
     "ip":c.peer.ip().to_string(),"port":c.peer.port(),"start":c.start,"last_activity":c.last,"idle":uptime(now-c.last),"uptime":uptime(now-c.start),
     "rtt":format_rtt(c.rtt),"subscriptions":c.sub_count(),"in_msgs":c.stats.in_msgs,"out_msgs":c.stats.out_msgs,"in_bytes":c.stats.in_bytes,"out_bytes":c.stats.out_bytes,
     "pending_bytes":c.pending.load(Ordering::Relaxed),"account":c.identity.account})
}
fn account_usage(b: &Broker, account: &str) -> (usize, usize, usize) {
    let (clients, subs) = b
        .clients
        .values()
        .filter(|c| c.connected && c.identity.account == account)
        .fold((0, 0), |(clients, subs), c| {
            (clients + 1, subs + c.sub_count())
        });
    // Current leaf transport is deliberately restricted to $G.
    let leafs = b
        .routes
        .as_ref()
        .filter(|r| r.is_leaf() && account == "$G")
        .map_or(0, |r| r.count());
    (clients, subs, leafs)
}

fn account_detail(b: &Broker, account: &str) -> Option<Value> {
    let a = b.cfg.accounts.get(account)?;
    let (clients, subs, leafs) = account_usage(b, account);
    // Unverified JWT accounts and partially resolved accounts are unsupported
    // on this server. Only fully validated static accounts can appear here.
    let mut detail = json!({"account_name":account,"name_tag":account,"update_time":b.last_reload,
        "jetstream_enabled":b.jetstream.enabled_for(account),"client_connections":clients,
        "subscriptions":subs,"leafnode_connections":leafs,"expired":false,"complete":true,
        "sublist_stats":b.interest.stats(account,subs)});
    let mut imports = Vec::new();
    if let Some(system) = &b.cfg.sys {
        if account == system {
            detail["is_system"] = true.into();
        }
        for service in crate::system::imports(b, account) {
            let share = matches!(service, crate::system::LocalService::User);
            imports.push(
                json!({"subject":service.remote(account),"to":service.local(),
                "local_subject":service.local(),"type":"service","account":system,
                "share":share,"invalid":false,"tracking":false}),
            );
        }
    }
    for service in &a.services {
        imports.push(json!({"subject":service.target,"to":service.source,
            "local_subject":service.source,"type":"service","account":service.account,
            "share":false,"invalid":false,"tracking":false}));
    }
    for (owner, provider) in &b.cfg.accounts {
        for stream in provider.streams.iter().filter(|m| m.account == account) {
            imports.push(
                json!({"subject":stream.source,"local_subject":stream.target,"type":"stream",
            "account":owner,"share":false,"invalid":false,"tracking":false}),
            );
        }
    }
    if !imports.is_empty() {
        detail["imports"] = Value::Array(imports);
    }
    for (source, target) in &a.mappings {
        detail["mappings"][source] = json!([{"subject":target,"weight":100}]);
    }
    Some(detail)
}

fn account_usage_stats(b: &Broker, account: &str, include_unused: bool) -> Option<Value> {
    let (clients, subs, leafs) = account_usage(b, account);
    if !include_unused && clients + leafs == 0 {
        return None;
    }
    let local = b.account_stats.get(account).copied().unwrap_or_default();
    let edge = b.edge_stats.get(account).copied().unwrap_or_default();
    let traffic = |msgs: u64, bytes: u64, edge_msgs: u64, edge_bytes: u64| {
        let mut value =
            json!({"msgs":msgs.saturating_add(edge_msgs),"bytes":bytes.saturating_add(edge_bytes)});
        for kind in ["gateways", "routes", "leafs"] {
            let active = b.routes.as_ref().is_some_and(|r| match kind {
                "leafs" => r.is_leaf(),
                "gateways" => r.is_gateway(),
                _ => !r.is_leaf() && !r.is_gateway(),
            });
            value[kind] = json!({"msgs":if active { edge_msgs } else { 0 }, "bytes":if active { edge_bytes } else { 0 }});
        }
        value
    };
    Some(
        json!({"acc":account,"name":account,"conns":clients,"total_conns":clients+leafs,"leafnodes":leafs,
        "num_subscriptions":subs,"sent":traffic(local.out_msgs,local.out_bytes,edge.out_msgs,edge.out_bytes),
        "received":traffic(local.in_msgs,local.in_bytes,edge.in_msgs,edge.in_bytes),
        "slow_consumers":b.account_slow.get(account).copied().unwrap_or(0)}),
    )
}

pub fn report(b: &Broker, target: &str) -> Option<Value> {
    report_scoped(b, target, None)
}
/// Account imports supply a separate scope, never a user-controlled query
/// parameter. This prevents an account name from being parsed as a URL.
pub fn report_scoped(b: &Broker, target: &str, scope: Option<&str>) -> Option<Value> {
    let (path, q) = target.split_once('?').unwrap_or((target, ""));
    let query: BTreeMap<_, _> = q
        .split('&')
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (k, decode(v))
        })
        .collect();
    let get = |key: &str| query.get(key).map(String::as_str).unwrap_or("");
    let yes = |key: &str| matches!(get(key), "1" | "true" | "yes" | "detail");
    let account = get("acc");
    let account = if account.is_empty() {
        get("account")
    } else {
        account
    };
    if scope.is_some() && (!matches!(path, "/connz" | "/accstatz") || scope == Some("")) {
        return None;
    }
    let account = scope.unwrap_or(account);
    let offset = get("offset").parse::<usize>().unwrap_or(0);
    let limit = get("limit")
        .parse::<usize>()
        .ok()
        .filter(|v| *v > 0)
        .unwrap_or(1024);
    let now = Utc::now();
    let connections = b.clients.len();
    let subscriptions: usize = b.clients.values().map(|c| c.sub_count()).sum();
    let route_count = b
        .routes
        .as_ref()
        .filter(|r| !r.is_leaf() && !r.is_gateway())
        .map_or(0, |r| r.count());
    let account_match = |a: &str| account.is_empty() || account == a;
    Some(match path {
        "/ipqueuesz" => ipqueues(b, parse_bool(get("all")).ok()?, get("queues")),
        "/healthz" => {
            if b.jetstream.has_storage_error() {
                json!({"status":"error","error":"JetStream storage error"})
            } else if yes("js-enabled-only") && !b.cfg.jetstream {
                json!({"status":"error","error":"JetStream not enabled"})
            } else {
                json!({"status":"ok"})
            }
        }
        "/varz" => {
            let mut v = b.info();
            let more = json!({"now":now,"start":b.start,"uptime":uptime(now-b.start),"max_connections":b.cfg.max_clients,
    "http_host":b.cfg.http_host.as_ref().unwrap_or(&b.cfg.host),"http_port":if b.cfg.https { 0 } else { b.cfg.monitor.unwrap_or(0) },"https_port":if b.cfg.https { b.cfg.monitor.unwrap_or(0) } else { 0 },"write_deadline":b.cfg.timeout.as_nanos() as u64,
    "max_pending":b.cfg.max_pending,"max_control_line":b.cfg.max_line,"connections":connections,"total_connections":b.total,
    "subscriptions":subscriptions,"in_msgs":b.stats.in_msgs,"in_bytes":b.stats.in_bytes,"out_msgs":b.stats.out_msgs,"out_bytes":b.stats.out_bytes,
    "slow_consumers":b.slow,"routes":route_count,"remotes":route_count,"ping_interval":b.cfg.ping_interval.as_nanos() as u64,"ping_max":b.cfg.max_pings,
    "config_load_time":b.last_reload,"config_digest":b.cfg.digest.as_deref().unwrap_or_default(),"auth_timeout":b.cfg.auth_timeout.as_secs_f64(),
    "cores":std::thread::available_parallelism().map(|n|n.get()).unwrap_or(1)});
            v.as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            // INFO and VARZ describe different surfaces.
            let map = v.as_object_mut().unwrap();
            map.remove("headers");
            map.remove("api_lvl");
            #[cfg(target_os = "linux")]
            b.usage.update(&mut v);
            v["tls_timeout"] = json!(b
                .cfg
                .transports
                .tls
                .as_ref()
                .map(|t| t.handshake_timeout())
                .unwrap_or(crate::transport_config::DEFAULT_TLS_TIMEOUT)
                .as_secs_f64());
            // This build issues an Ed25519 server key at startup and cannot
            // accept operator-key configurations (rejected at parse time).
            if nkeys::KeyPair::from_public_key(&b.id).is_ok() {
                v["key_algorithms"] = json!(["ed25519"]);
            }
            v["http_base_path"] = json!(&b.cfg.http_base);
            v["http_req_stats"] = json!(b.http_requests);
            v["max_connect_line"] = json!(b.cfg.max_connect_line);
            b.cfg.properties.annotate(&mut v);
            if let Some(label) = b.cfg.write_timeout.label() {
                v["write_timeout"] = json!(label);
            }
            v["stale_connections"] = json!(b.stale);
            v["stale_connection_stats"] = json!({"clients":b.stale});
            v["slow_consumer_stats"] = json!({"clients":b.slow});
            let mut total = b.stats;
            for other in b.edge_stats.values() {
                total.in_msgs = total.in_msgs.saturating_add(other.in_msgs);
                total.out_msgs = total.out_msgs.saturating_add(other.out_msgs);
                total.in_bytes = total.in_bytes.saturating_add(other.in_bytes);
                total.out_bytes = total.out_bytes.saturating_add(other.out_bytes);
            }
            v["in_msgs"] = json!(total.in_msgs);
            v["out_msgs"] = json!(total.out_msgs);
            v["in_bytes"] = json!(total.in_bytes);
            v["out_bytes"] = json!(total.out_bytes);
            v["in_client_msgs"] = json!(b.stats.in_msgs);
            v["out_client_msgs"] = json!(b.stats.out_msgs);
            v["in_client_bytes"] = json!(b.stats.in_bytes);
            v["out_client_bytes"] = json!(b.stats.out_bytes);
            v["leafnodes"] = json!(b
                .routes
                .as_ref()
                .filter(|r| r.is_leaf())
                .map_or(0, |r| r.count()));
            if let Some(sys) = &b.cfg.sys {
                v["system_account"] = json!(sys);
            }
            if let Some(addr) = b.cfg.profile {
                v["prof_port"] = json!(addr);
            }
            if b.cfg.cluster.is_none() {
                v["cluster"] = json!({});
            }
            if b.cfg.gateway.is_none() {
                v["gateway"] = json!({});
            }
            if b.cfg.leaf.is_none() {
                v["leaf"] = json!({});
            }
            if b.cfg.transports.mqtt.is_none() {
                v["mqtt"] = json!({});
            }
            if b.cfg.transports.ws.is_none() {
                v["websocket"] = json!({});
            }
            if let Some(c) = &b.cfg.cluster {
                v["cluster"] = json!({"name":b.cluster_name(),"addr":c.listen.ip().to_string(),"cluster_port":b.routes.as_ref().map(|r|r.local_addr().port()).unwrap_or(c.listen.port()),"pool_size":b.cfg.route_options.pool_size.map(|n|n as i32).unwrap_or(-1)})
            }
            if b.cfg.jetstream {
                let mut stats = js_stats(b, account, JsOptions::default());
                let config = stats["config"].take();
                stats.as_object_mut().unwrap().retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "memory"
                            | "storage"
                            | "reserved_memory"
                            | "reserved_storage"
                            | "accounts"
                            | "ha_assets"
                            | "api"
                    )
                });
                v["jetstream"] = json!({"stats":stats,"config":config,"limits":{"default_max_consumers":nats_rust_jetstream::DEFAULT_MAX_CONSUMERS}});
            }
            v
        }
        "/connz" => {
            let mut rows = Vec::new();
            let cid_filter = get("cid").parse::<u64>().ok();
            for (&cid, c) in &b.clients {
                if !account_match(&c.identity.account)
                    || cid_filter.is_some_and(|x| cid != x)
                    || !get("user").is_empty() && get("user") != c.identity.name
                {
                    continue;
                }
                let mut row = connection(cid, c, now);
                if yes("auth") && !c.identity.name.is_empty() {
                    row["authorized_user"] = c.identity.name.clone().into()
                }
                if get("subs") == "detail" {
                    row["subscriptions_list_detail"] = Value::Array(
                        c.subs
                            .iter()
                            .map(|(sid, s)| sub_row(cid, None, sid, s))
                            .collect(),
                    )
                } else if yes("subs") {
                    row["subscriptions_list"] =
                        Value::Array(c.subs.values().map(|s| s.pattern.clone().into()).collect())
                }
                rows.push(row);
            }
            if get("state") == "closed" {
                rows.clear()
            }
            if matches!(get("state"), "closed" | "any") {
                for record in &b.closed {
                    if !account_match(record["account"].as_str().unwrap_or(""))
                        || cid_filter.is_some_and(|x| record["cid"] != x)
                        || !get("user").is_empty() && record["authorized_user"] != get("user")
                    {
                        continue;
                    }
                    let mut row = record.clone();
                    if !yes("auth") {
                        row.as_object_mut().unwrap().remove("authorized_user");
                    }
                    rows.push(row)
                }
            }
            // Account names are needed for filtering, but are not public
            // in a regular CONNZ row. Never expose a user's name by default.
            for row in &mut rows {
                let object = row.as_object_mut().unwrap();
                if !yes("auth") || object.get("account").and_then(Value::as_str) == Some("$G") {
                    object.remove("account");
                }
                if let Some(name) = object.get("account").cloned() {
                    object.insert("name_tag".into(), name);
                }
                if !yes("auth") || object.get("authorized_user").and_then(Value::as_str) == Some("")
                {
                    object.remove("authorized_user");
                }
            }
            let sort = match get("sort") {
                "msgs_to" | "out_msgs" => "out_msgs",
                "msgs_from" | "in_msgs" => "in_msgs",
                "bytes_to" | "out_bytes" => "out_bytes",
                "bytes_from" | "in_bytes" => "in_bytes",
                "subs" => "subscriptions",
                "pending" => "pending_bytes",
                _ => "cid",
            };
            if sort != "cid" {
                rows.sort_by_key(|r| std::cmp::Reverse(r[sort].as_u64().unwrap_or(0)))
            }
            let total = rows.len();
            let rows: Vec<_> = rows.into_iter().skip(offset).take(limit).collect();
            json!({"server_id":b.id,"now":now,"total":total,"num_connections":rows.len(),"offset":offset,"limit":limit,"connections":rows})
        }
        "/subsz" | "//subsz" | "/subscriptionsz" => {
            let mut rows = Vec::new();
            let mut total = 0;
            for (&cid, c) in &b.clients {
                if account_match(&c.identity.account) {
                    for (sid, s) in &c.subs {
                        if !get("test").is_empty() && !subject::matches(&s.pattern, get("test")) {
                            continue;
                        }
                        if yes("subs") && total >= offset && rows.len() < limit {
                            rows.push(sub_row(cid, Some(&c.identity.account), sid, s))
                        }
                        total += 1
                    }
                }
            }
            let mut v =
                json!({"server_id":b.id,"now":now,"total":total,"offset":offset,"limit":limit});
            let scoped = b
                .clients
                .values()
                .filter(|c| account_match(&c.identity.account))
                .map(|c| c.sub_count())
                .sum();
            let stats = b.interest.stats(account, scoped);
            v.as_object_mut()
                .unwrap()
                .extend(stats.as_object().unwrap().clone());
            if yes("subs") {
                v["subscriptions_list"] = Value::Array(rows)
            }
            v
        }
        "/routez" => {
            let rows=b.routes.as_ref().filter(|r|!r.is_leaf() && !r.is_gateway()).map(|r|r.peers()).unwrap_or_default().into_iter().map(|p|{
    let start=DateTime::<Utc>::from(p.start);let last=DateTime::<Utc>::from(p.last_activity);
    let mut row=json!({"rid":p.rid,"remote_id":p.server_id,"remote_name":p.server_name,"did_solicit":p.dialed,"is_configured":p.configured,
      "ip":p.addr.ip().to_string(),"port":p.addr.port(),"start":start,"last_activity":last,"uptime":uptime(now-start),"idle":uptime(now-last),"pending_size":p.pending_bytes,
      "subscriptions":p.subscriptions,"in_msgs":p.in_msgs,"out_msgs":p.out_msgs,"in_bytes":p.in_bytes,"out_bytes":p.out_bytes});
    if let Some(account)=p.account {row["account"]=json!(account);}
    row
   }).collect::<Vec<_>>();
            json!({"server_id":b.id,"server_name":b.name,"now":now,"num_routes":rows.len(),"routes":rows})
        }
        "/gatewayz" => {
            let mut v =
                json!({"server_id":b.id,"now":now,"outbound_gateways":{},"inbound_gateways":{}});
            if let (Some(g), Some(r)) = (&b.cfg.gateway, &b.routes) {
                v["name"] = json!(g.name);
                v["host"] = json!(g.listen.ip().to_string());
                v["port"] = json!(r.local_addr().port());
                for p in r.peers() {
                    let start = DateTime::<Utc>::from(p.start);
                    let last = DateTime::<Utc>::from(p.last_activity);
                    let configured = g.remote.as_ref().is_some_and(|(n, _)| n == &p.gateway);
                    let entry = json!({"configured":configured,"connection":{
                        "cid":p.rid,"name":p.server_name,"ip":p.addr.ip().to_string(),"port":p.addr.port(),
                        "start":start,"last_activity":last,"uptime":uptime(now-start),"idle":uptime(now-last),
                        "pending_bytes":p.pending_bytes,"subscriptions":p.subscriptions,
                        "in_msgs":p.in_msgs,"out_msgs":p.out_msgs,"in_bytes":p.in_bytes,"out_bytes":p.out_bytes
                    }});
                    if p.dialed {
                        v["outbound_gateways"][&p.gateway] = entry;
                    } else {
                        v["inbound_gateways"][&p.gateway] = json!([entry]);
                    }
                }
            }
            v
        }
        "/leafz" => {
            let peers = b
                .routes
                .as_ref()
                .filter(|r| r.is_leaf())
                .map(|r| r.peers())
                .unwrap_or_default();
            let rows=peers.into_iter().map(|p|json!({"id":p.rid,"name":p.server_name,"is_spoke":p.dialed,"account":"$G","ip":p.addr.ip().to_string(),"port":p.addr.port(),"in_msgs":p.in_msgs,"out_msgs":p.out_msgs,"in_bytes":p.in_bytes,"out_bytes":p.out_bytes,"subscriptions":p.subscriptions})).collect::<Vec<_>>();
            json!({"server_id":b.id,"now":now,"leafnodes":rows.len(),"leafs":rows})
        }
        "/accountz" => {
            let mut v = json!({"server_id":b.id,"now":now});
            if let Some(sys) = &b.cfg.sys {
                v["system_account"] = json!(sys);
            }
            if account.is_empty() {
                v["accounts"] = json!(b.cfg.accounts.keys().collect::<Vec<_>>())
            } else {
                v["account_detail"] = account_detail(b, account)?;
            }
            v
        }
        "/accstatz" => {
            let rows = b
                .cfg
                .accounts
                .keys()
                .filter(|acct| account_match(acct))
                .filter_map(|acct| {
                    account_usage_stats(b, acct, !account.is_empty() || yes("include_unused"))
                })
                .collect::<Vec<_>>();
            json!({"server_id":b.id,"now":now,"account_statz":rows})
        }
        "/jsz" => js_stats(
            b,
            account,
            JsOptions {
                accounts: yes("accounts") || !account.is_empty(),
                streams: yes("streams"),
                consumers: yes("consumers"),
                config: yes("config"),
                offset,
                limit,
            },
        ),
        _ => return None,
    })
}
#[derive(Default)]
struct JsOptions {
    accounts: bool,
    streams: bool,
    consumers: bool,
    config: bool,
    offset: usize,
    limit: usize,
}

fn js_stats(b: &Broker, account: &str, options: JsOptions) -> Value {
    let enabled = b.cfg.jetstream;
    let mut v = json!({"server_id":b.id,"now":Utc::now(),"api":{"total":0,"errors":0,"level":if enabled {5} else {0}}});
    if enabled {
        v["limits"] = json!({"default_max_consumers":nats_rust_jetstream::DEFAULT_MAX_CONSUMERS});
        // No automatic memory/disk quota calculation or background sync
        // interval in this engine. Commit writes are synchronously fsynced.
        v["config"] = json!({"max_memory":-1,"max_storage":-1,
            "store_dir":b.cfg.store_dir.join("jetstream-rust"),
            "strict":true,"sync_always":true});
    } else {
        v["disabled"] = json!(true);
        v["config"] = json!({"max_memory":0,"max_storage":0});
    }
    let include = options.accounts || options.streams || options.consumers;
    let mut rows = Vec::new();
    for name in b.jetstream.account_names() {
        if account.is_empty() || name == account {
            let Some(mut stats) =
                b.jetstream
                    .account_stats(name, options.streams, options.consumers, options.config)
            else {
                continue;
            };
            stats["name"] = json!(name);
            stats["id"] = json!(name);
            rows.push(stats)
        }
    }
    for k in [
        "memory",
        "storage",
        "reserved_memory",
        "reserved_storage",
        "accounts",
        "ha_assets",
        "streams",
        "consumers",
        "messages",
        "bytes",
    ] {
        v[k] = rows
            .iter()
            .filter_map(|r| r[k].as_u64())
            .fold(0u64, u64::saturating_add)
            .into();
    }
    v["total"] = json!(rows.len());
    for k in ["total", "errors"] {
        v["api"][k] = rows
            .iter()
            .filter_map(|r| r["api"][k].as_u64())
            .fold(0u64, u64::saturating_add)
            .into();
    }
    if include {
        let mut details = Vec::new();
        for mut row in rows.into_iter().skip(options.offset).take(options.limit) {
            row.as_object_mut().unwrap().retain(|k, _| {
                !matches!(
                    k.as_str(),
                    "streams" | "consumers" | "messages" | "bytes" | "total"
                )
            });
            details.push(row);
        }
        if !details.is_empty() {
            v["account_details"] = Value::Array(details);
        }
    }
    v
}
async fn serve(mut stream: BoxIo, s: Shared) -> std::io::Result<()> {
    let mut buf = [0u8; 8192];
    let mut n = 0;
    while n < buf.len() && !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
        let m = stream.read(&mut buf[n..]).await?;
        if m == 0 {
            return Ok(());
        }
        n += m;
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let mut fields = req.split_ascii_whitespace();
    let method = fields.next().unwrap_or("");
    let target = fields.next().unwrap_or("/");
    let base = s.lock().unwrap().cfg.http_base.clone();
    let path = target
        .strip_prefix(&base)
        .filter(|s| s.is_empty() || s.starts_with('/'))
        .unwrap_or("/not-found");
    let (route, params) = path.split_once('?').unwrap_or((path, ""));
    let bool_error = if route == "/ipqueuesz" {
        params
            .split('&')
            .filter_map(|raw| raw.strip_prefix("all="))
            .last()
            .and_then(|v| parse_bool(&decode(v)).err())
    } else {
        None
    };
    let (status, mime, body) = if !matches!(method, "GET" | "HEAD") {
        (
            "405 Method Not Allowed",
            "text/plain",
            "Method Not Allowed".into(),
        )
    } else if let Some(error) = bool_error {
        ("400 Bad Request", "text/plain; charset=utf-8", error)
    } else if route == "/raftz" {
        (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "No Raft nodes registered".into(),
        )
    } else if path == "/" || path.is_empty() {
        let links = [
            "varz",
            "connz",
            "subsz",
            "accountz",
            "accstatz",
            "routez",
            "leafz",
            "gatewayz",
            "jsz",
            "healthz",
            "ipqueuesz",
            "raftz",
        ]
        .map(|p| format!("<li><a href='{base}/{p}'>{p}</a></li>"))
        .join("");
        (
            "200 OK",
            "text/html; charset=utf-8",
            format!(
                "<!doctype html><title>NATS server</title><h1>NATS server</h1><ul>{links}</ul>"
            ),
        )
    } else {
        let r = {
            let mut b = s.lock().unwrap();
            // Limit cardinality to implemented monitoring routes.
            if matches!(
                route,
                "/varz"
                    | "/connz"
                    | "/subsz"
                    | "/subscriptionsz"
                    | "/accountz"
                    | "/accstatz"
                    | "/routez"
                    | "/leafz"
                    | "/gatewayz"
                    | "/jsz"
                    | "/healthz"
                    | "/ipqueuesz"
            ) {
                let n = b.http_requests.entry(route.to_owned()).or_default();
                *n = n.saturating_add(1);
            }
            report(&b, path)
        };
        match r {
            Some(v) => {
                let code = if v["status"] == "error" {
                    "503 Service Unavailable"
                } else {
                    "200 OK"
                };
                (code, "application/json", v.to_string())
            }
            None => ("404 Not Found", "text/plain", "404 page not found\n".into()),
        }
    };
    stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await?;
    if method != "HEAD" {
        stream.write_all(body.as_bytes()).await?
    }
    stream.shutdown().await
}
