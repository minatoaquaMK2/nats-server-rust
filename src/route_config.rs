//! Cluster options for trusted, explicitly configured local routes.
use crate::fields::{boolean, check, field, object, strings, text, Res};
use nats_conf::Map;
use nats_rust_routes::{RouteOptions, ServerConfig};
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

fn advertise(raw: &str) -> Res<SocketAddr> {
    let raw = raw.trim();
    if raw.contains("://") {
        return Err("advertise expects a loopback host[:port]".into());
    }
    let host = raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw);
    let ip = if host.eq_ignore_ascii_case("localhost") {
        Some(IpAddr::V4(Ipv4Addr::LOCALHOST))
    } else {
        host.parse::<IpAddr>().ok()
    };
    if let Some(ip) = ip {
        if !ip.is_loopback() {
            return Err("only loopback addresses may be advertised".into());
        }
        return Ok(SocketAddr::new(ip, 0));
    }
    endpoint(raw, None)
}

#[cfg(test)]
fn configure(
    top: &Map,
    cli: &[(String, String)],
    host: &str,
    max_payload: usize,
) -> Res<Option<ServerConfig>> {
    configure_with_options(top, cli, host, max_payload).map(|v| v.0)
}

pub fn configure_with_options(
    top: &Map,
    cli: &[(String, String)],
    host: &str,
    max_payload: usize,
) -> Res<(Option<ServerConfig>, RouteOptions)> {
    let mut options = RouteOptions::default();
    let mut pool_off = false;
    if let Some(value) = field(top, &["client_advertise"]) {
        options.client_advertise = Some(advertise(&text(value)?)?);
    }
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
                "accounts",
                "compression",
                "cluster_advertise",
                "advertise",
                "no_advertise",
                "connect_retries",
            ],
        )?;
        if let Some(v) = field(m, &["cluster_advertise", "advertise"]) {
            options.cluster_advertise = Some(advertise(&text(v)?)?);
        }
        if let Some(v) = field(m, &["no_advertise"]) {
            options.no_advertise = boolean(v)?;
        }
        if let Some(v) = field(m, &["connect_retries"]) {
            options.connect_retries = text(v)?
                .parse()
                .map_err(|_| "invalid cluster connect_retries")?;
        }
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
        // An omitted size and zero both select the Go default of three.
        // An explicit -1 opts out of pooling and dedicated accounts.
        if let Some(v) = field(m, &["pool_size"]) {
            let size = text(v)?
                .parse::<i32>()
                .map_err(|_| "invalid cluster.pool_size")?;
            options.pool_size = match size {
                -1 => {
                    pool_off = true;
                    None
                }
                0 => Some(3),
                1..=32 => Some(size as usize),
                _ => return Err("cluster.pool_size must be -1 or 0..32".into()),
            };
        }
        if let Some(v) = field(m, &["accounts"]) {
            if pool_off {
                return Err("pinned accounts require route pooling".into());
            }
            options.pool_size.get_or_insert(3);
            if !matches!(v, nats_conf::Value::Array(_)) {
                return Err("cluster.accounts must be an array".into());
            }
            options.pinned_accounts = strings(v)?;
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
            "client_advertise" => options.client_advertise = Some(advertise(value)?),
            "cluster_advertise" => options.cluster_advertise = Some(advertise(value)?),
            "connect_retries" => {
                options.connect_retries = value
                    .parse()
                    .map_err(|_| "invalid cluster connect_retries")?
            }
            "no_advertise" => {
                options.no_advertise = match value.as_str() {
                    "" | "true" | "1" => true,
                    "false" | "0" => false,
                    _ => return Err("invalid no_advertise".into()),
                }
            }
            "routes" => seeds = Some(vec![value.clone()]),
            _ => (),
        }
    }
    if cluster.is_none() && listen.is_none() && name.is_none() && seeds.is_none() {
        return Ok((None, options));
    }
    let listen = endpoint(
        &listen.ok_or("cluster requires listen or port")?,
        Some(&cluster_host),
    )?;
    let cluster_name = name.unwrap_or_default();
    if cluster_name.contains(char::is_whitespace) || cluster_name.contains('\0') {
        return Err("invalid cluster name".into());
    }
    let seeds = seeds
        .unwrap_or_default()
        .iter()
        .flat_map(|line| line.split(','))
        .map(|s| endpoint(s, None))
        .collect::<Res<Vec<_>>>()?;
    if seeds.contains(&listen) {
        return Err("cluster route points to own listener".into());
    }
    if !pool_off {
        options.pool_size.get_or_insert(3);
    }
    if options.pool_size.is_some() {
        if seeds.len() > 1 {
            return Err("only one seed is supported for pooled routes".into());
        }
        let no_system = field(top, &["no_system", "no_sys_acc", "no_system_account"])
            .map(boolean)
            .transpose()?
            .unwrap_or(false);
        let system = field(top, &["system", "system_account"])
            .map(text)
            .transpose()?
            .unwrap_or_else(|| "$SYS".to_string());
        if !no_system && !options.pinned_accounts.contains(&system) {
            options.pinned_accounts.push(system.clone());
        }
        if options.pinned_accounts.len() > 32 {
            return Err("at most 32 dedicated routes".into());
        }
        let declared = field(top, &["accounts"]);
        for (i, name) in options.pinned_accounts.iter().enumerate() {
            if name.is_empty()
                || name.contains(char::is_whitespace)
                || name.contains('\0')
                || options.pinned_accounts[..i].contains(name)
            {
                return Err("invalid or duplicate dedicated route account".into());
            }
            if !no_system && name == &system {
                continue;
            }
            let valid = match declared {
                Some(nats_conf::Value::Map(m)) => m.contains_key(name),
                Some(v @ nats_conf::Value::Array(_)) => strings(v)?.contains(name),
                _ => false,
            };
            if !valid {
                return Err(format!("unknown dedicated route account {name:?}"));
            }
        }
    }
    Ok((
        Some(ServerConfig {
            server_id: String::new(),
            server_name: String::new(),
            cluster_name,
            listen,
            seeds,
            max_payload,
        }),
        options,
    ))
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
            ("pool_size", V::Integer(-2)),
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

    #[test]
    fn cluster_cli_without_name_and_local_advertisements() {
        let cli = [
            ("cluster_listen".into(), "nats://127.0.0.1:6222".into()),
            ("cluster_advertise".into(), "127.0.0.1:7222".into()),
            ("client_advertise".into(), "localhost".into()),
            ("no_advertise".into(), "true".into()),
            ("connect_retries".into(), "5".into()),
        ];
        let (config, options) = configure_with_options(&Map::new(), &cli, "0.0.0.0", 512).unwrap();
        assert_eq!(config.unwrap().cluster_name, "");
        assert_eq!(options.pool_size, Some(3));
        assert_eq!(options.pinned_accounts, ["$SYS"]);
        assert!(options.no_advertise);
        assert_eq!(options.connect_retries, 5);
        assert_eq!(options.cluster_advertise.unwrap().port(), 7222);
        assert_eq!(options.client_advertise.unwrap().port(), 0);
        assert!(advertise("0.0.0.0:6222").is_err());
    }

    #[test]
    fn absent_and_zero_use_three_shared_routes_unless_disabled() {
        for (value, expected) in [(None, Some(3)), (Some(0), Some(3)), (Some(-1), None)] {
            let mut cluster = Map::new();
            cluster.insert("listen".into(), V::String("127.0.0.1:6222".into()));
            if let Some(size) = value {
                cluster.insert("pool_size".into(), V::Integer(size));
            }
            let mut top = Map::new();
            top.insert("cluster".into(), V::Map(cluster));
            let (_, options) = configure_with_options(&top, &[], "127.0.0.1", 1024).unwrap();
            assert_eq!(options.pool_size, expected);
            assert_eq!(options.pinned_accounts.is_empty(), expected.is_none());
        }
    }

    #[test]
    fn explicit_pool_and_account_pins() {
        let mut cluster = Map::new();
        cluster.insert("listen".into(), V::String("127.0.0.1:6222".into()));
        cluster.insert("pool_size".into(), V::Integer(3));
        cluster.insert("accounts".into(), V::Array(vec![V::String("P".into())]));
        let mut top = Map::new();
        top.insert("cluster".into(), V::Map(cluster));
        assert!(configure_with_options(&top, &[], "127.0.0.1", 1024).is_err());
        top.insert("accounts".into(), V::Array(vec![V::String("P".into())]));
        let (_, o) = configure_with_options(&top, &[], "127.0.0.1", 1024).unwrap();
        assert_eq!(o.pool_size, Some(3));
        assert_eq!(o.pinned_accounts, ["P", "$SYS"]);
        top.insert("no_sys_acc".into(), V::Bool(true));
        let (_, o) = configure_with_options(&top, &[], "127.0.0.1", 1024).unwrap();
        assert_eq!(o.pinned_accounts, ["P"]);
    }
}
