//! Cluster options for trusted, explicitly configured local routes.
use crate::fields::{boolean, check, field, object, strings, text, Res};
use nats_conf::Map;
use nats_rust_routes::ServerConfig;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

fn endpoint(raw: &str, fallback: Option<&str>) -> Res<SocketAddr> {
    let raw = raw.trim();
    let addr = raw
        .strip_prefix("nats-route://")
        .or_else(|| raw.strip_prefix("nats://"))
        .unwrap_or(raw);
    if addr.contains(['@', '/', '?', '#']) || addr.contains(char::is_whitespace) {
        return Err(
            "unsupported cluster URL: expected plain loopback host:port without credentials".into(),
        );
    }
    let (explicit, port) = crate::config::listen(addr).map_err(|_| "invalid cluster endpoint")?;
    let host = explicit
        .as_deref()
        .or(fallback)
        .ok_or("route needs a host and port")?;
    let ip = match host {
        "localhost" => IpAddr::V4(Ipv4Addr::LOCALHOST),
        h => h
            .parse::<IpAddr>()
            .map_err(|_| "invalid cluster IP; use a loopback address")?,
    };
    if !ip.is_loopback() || port == 0 && fallback.is_none() {
        return Err("routes are restricted to loopback; use a nonzero seed port".into());
    }
    Ok(SocketAddr::new(ip, port))
}

pub fn configure(
    top: &Map,
    cli: &[(String, String)],
    host: &str,
    max_payload: usize,
) -> Res<Option<ServerConfig>> {
    let mut cluster_host = host.to_string();
    let mut listen = None;
    let mut name = field(top, &["cluster_name"]).map(text).transpose()?;
    let mut seeds = field(top, &["routes"]).map(strings).transpose()?;
    let cluster = field(top, &["cluster"]);
    if let Some(value) = cluster {
        let m = object(value)?;
        check(
            m,
            &[
                "name",
                "listen",
                "host",
                "net",
                "addr",
                "port",
                "routes",
                "pool_size",
                "compression",
            ],
        )?;
        if let Some(n) = field(m, &["name"]) {
            name = Some(text(n)?);
        }
        if let Some(h) = field(m, &["host", "net", "addr"]) {
            cluster_host = text(h)?;
        }
        let port = field(m, &["port"]);
        let bind = field(m, &["listen"]);
        if port.is_some() && bind.is_some() {
            return Err("specify either cluster.listen or cluster.port".into());
        }
        if let Some(v) = bind.or(port) {
            listen = Some(text(v)?);
        }
        if let Some(v) = field(m, &["routes"]) {
            if seeds.is_some() {
                return Err("specify only one set of routes".into());
            }
            seeds = Some(strings(v)?);
        }
        if let Some(v) = field(m, &["pool_size"]) {
            if text(v)? != "-1" {
                return Err("only unpooled routes (pool_size: -1) are supported".into());
            }
        }
        if let Some(v) = field(m, &["compression"]) {
            if boolean(v)? {
                return Err("only compression: off is supported for routes".into());
            }
        }
    }
    for (key, value) in cli {
        match key.as_str() {
            "cluster" | "cluster_listen" => listen = Some(value.clone()),
            "cluster_name" => name = Some(value.clone()),
            "routes" => seeds = Some(vec![value.clone()]),
            _ => (),
        }
    }
    if cluster.is_none() && listen.is_none() && name.is_none() && seeds.is_none() {
        return Ok(None);
    }
    let listen = endpoint(
        &listen.ok_or("cluster requires listen or port")?,
        Some(&cluster_host),
    )?;
    let cluster_name = name
        .filter(|v| !v.is_empty() && !v.contains(char::is_whitespace) && !v.contains('\0'))
        .ok_or("cluster requires an explicit nonempty name")?;
    let seeds = seeds
        .unwrap_or_default()
        .iter()
        .flat_map(|line| line.split(','))
        .map(|s| endpoint(s, None))
        .collect::<Res<Vec<_>>>()?;
    if seeds.contains(&listen) {
        return Err("cluster route points to own listener".into());
    }
    Ok(Some(ServerConfig {
        server_id: String::new(),
        server_name: String::new(),
        cluster_name,
        listen,
        seeds,
        max_payload,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nats_conf::Value as V;

    #[test]
    fn cluster_options_with_cli_override() {
        let mut cluster = Map::new();
        cluster.insert("name".into(), V::String("local".into()));
        cluster.insert("listen".into(), V::String("127.0.0.1:-1".into()));
        cluster.insert("pool_size".into(), V::Integer(-1));
        cluster.insert("compression".into(), V::Bool(false));
        let mut top = Map::new();
        top.insert("cluster".into(), V::Map(cluster));
        let cli = vec![
            ("cluster_name".into(), "FIRST".into()),
            (
                "routes".into(),
                "nats-route://127.0.0.1:6201,nats://[::1]:6202".into(),
            ),
        ];
        let options = configure(&top, &cli, "0.0.0.0", 1024).unwrap().unwrap();
        assert_eq!(options.listen, "127.0.0.1:0".parse().unwrap());
        assert_eq!(options.cluster_name, "FIRST");
        assert_eq!(options.seeds.len(), 2);
    }
    #[test]
    fn no_implicit_exposure_or_auth_downgrade() {
        assert!(configure(&Map::new(), &[], "0.0.0.0", 123)
            .unwrap()
            .is_none());
        for addr in [
            "0.0.0.0:6222",
            "nats://user:test@127.0.0.1:6222",
            "tls://127.0.0.1:6222",
            "localhost:0",
        ] {
            assert!(endpoint(addr, None).is_err());
        }
        for (key, value) in [
            ("authorization", V::Map(Map::new())),
            ("pool_size", V::Integer(3)),
            ("compression", V::Bool(true)),
            ("tls", V::Bool(true)),
        ] {
            let mut cluster = Map::new();
            cluster.insert(key.into(), value);
            cluster.insert("name".into(), V::String("local".into()));
            cluster.insert("listen".into(), V::String("127.0.0.1:6222".into()));
            let mut top = Map::new();
            top.insert("cluster".into(), V::Map(cluster));
            assert!(configure(&top, &[], "127.0.0.1", 123).is_err());
        }
    }
}
