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
fn sub_row(cid: u64, acct: &str, sid: &str, sub: &Subscription) -> Value {
    let mut v =
        json!({"account":acct,"subject":sub.pattern,"sid":sid,"msgs":sub.delivered,"cid":cid});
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
pub fn connection(cid: u64, c: &crate::broker::Client, now: DateTime<Utc>) -> Value {
    json!({"cid":cid,"name":c.opts.name,"lang":c.opts.lang,"version":c.opts.version,"kind":"Client","type":if c.mqtt{"mqtt"}else if c.ws{"websocket"}else{"nats"},
     "ip":c.peer.ip().to_string(),"port":c.peer.port(),"start":c.start,"last_activity":c.last,"idle":uptime(now-c.last),"uptime":uptime(now-c.start),
     "subscriptions":c.sub_count(),"in_msgs":c.stats.in_msgs,"out_msgs":c.stats.out_msgs,"in_bytes":c.stats.in_bytes,"out_bytes":c.stats.out_bytes,
     "pending_bytes":c.pending.load(Ordering::Relaxed),"account":c.identity.account})
}
pub fn report(b: &Broker, target: &str) -> Option<Value> {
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
        "/healthz" => {
            if b.engines.values().any(|e| e.storage_error().is_some()) {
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
    "config_load_time":b.last_reload,"config_digest":b.cfg.digest,"auth_required":b.cfg.requires_auth(),"auth_timeout":b.cfg.auth_timeout.as_secs_f64(),
    "cores":std::thread::available_parallelism().map(|n|n.get()).unwrap_or(1)});
            v.as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            if !b.cfg.http_base.is_empty() {
                v["http_base_path"] = json!(&b.cfg.http_base);
            }
            if let Some(c) = &b.cfg.cluster {
                v["cluster"] = json!({"name":b.cluster_name(),"addr":c.listen.ip().to_string(),"cluster_port":b.routes.as_ref().map(|r|r.local_addr().port()).unwrap_or(c.listen.port()),"pool_size":b.cfg.route_options.pool_size.map(|n|n as i32).unwrap_or(-1)})
            }
            if b.cfg.jetstream {
                v["jetstream"] = json!({"stats":js_stats(b,account,false,false)})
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
                if yes("auth") {
                    row["authorized_user"] = c.identity.name.clone().into()
                }
                if get("subs") == "detail" {
                    row["subscriptions_list_detail"] = Value::Array(
                        c.subs
                            .iter()
                            .map(|(sid, s)| sub_row(cid, &c.identity.account, sid, s))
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
                            rows.push(sub_row(cid, &c.identity.account, sid, s))
                        }
                        total += 1
                    }
                }
            }
            let mut v = json!({"server_id":b.id,"now":now,"num_subscriptions":subscriptions,"total":total,"offset":offset,"limit":limit});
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
            let mut v = json!({"server_id":b.id,"now":now,"system_account":b.cfg.sys});
            if account.is_empty() {
                v["accounts"] = json!(b.cfg.accounts.keys().collect::<Vec<_>>())
            } else if let Some(a) = b.cfg.accounts.get(account) {
                v["account_detail"] = json!({"account_name":account,"jetstream":a.jetstream,"clients":b.clients.iter().filter_map(|(id,c)|(c.identity.account==account).then_some(id)).collect::<Vec<_>>()})
            } else {
                return None;
            }
            v
        }
        "/accstatz" => {
            let mut rows = Vec::new();
            for acct in b.cfg.accounts.keys() {
                if !account_match(acct) {
                    continue;
                }
                let clients: Vec<_> = b
                    .clients
                    .values()
                    .filter(|c| c.identity.account == *acct)
                    .collect();
                if clients.is_empty() && account.is_empty() && !yes("include_unused") {
                    continue;
                }
                let s = b.account_stats.get(acct).copied().unwrap_or_default();
                rows.push(json!({"acc":acct,"conns":clients.len(),"total_conns":clients.len(),"subscriptions":clients.iter().map(|c|c.sub_count()).sum::<usize>(),
      "sent":{"msgs":s.out_msgs,"bytes":s.out_bytes},"received":{"msgs":s.in_msgs,"bytes":s.in_bytes},"slow_consumers":0}));
            }
            json!({"server_id":b.id,"now":now,"account_statz":rows})
        }
        "/jsz" => js_stats(b, account, yes("streams"), yes("consumers")),
        _ => return None,
    })
}
fn js_stats(b: &Broker, account: &str, streams: bool, consumers: bool) -> Value {
    let mut v = json!({"server_id":b.id,"server_name":b.name,"now":Utc::now(),"disabled":!b.cfg.jetstream,"api":{"total":0,"errors":0,"level":5}});
    let mut rows = Vec::new();
    for (name, e) in &b.engines {
        if account.is_empty() || name == account {
            let mut stats = e.stats_with_details(streams, consumers);
            stats["name"] = name.clone().into();
            rows.push(stats)
        }
    }
    for k in [
        "memory",
        "storage",
        "reserved_memory",
        "reserved_storage",
        "accounts",
        "streams",
        "consumers",
        "messages",
        "bytes",
    ] {
        v[k] = rows
            .iter()
            .map(|r| r[k].as_u64().unwrap_or_default())
            .sum::<u64>()
            .into();
    }
    for k in ["total", "errors"] {
        v["api"][k] = rows
            .iter()
            .map(|r| r["api"][k].as_u64().unwrap_or_default())
            .sum::<u64>()
            .into()
    }
    if !rows.is_empty() {
        v["account_details"] = Value::Array(rows)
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
    let (status, mime, body) = if !matches!(method, "GET" | "HEAD") {
        (
            "405 Method Not Allowed",
            "text/plain",
            "Method Not Allowed".into(),
        )
    } else if path == "/" || path.is_empty() {
        let links = [
            "varz", "connz", "subsz", "accountz", "accstatz", "routez", "leafz", "gatewayz", "jsz",
            "healthz",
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
        let r = report(&s.lock().unwrap(), path);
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
