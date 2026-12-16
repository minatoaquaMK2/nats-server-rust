//! Local one-link leaf configuration. No credentials or implicit discovery.
use crate::fields::{array, boolean, check, field, object, strings, text, Res};
use nats_conf::Map;
use nats_rust_routes::LeafConfig;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

fn endpoint(raw: &str, host: Option<&str>) -> Res<SocketAddr> {
    let raw = raw.trim();
    let addr = if host.is_none() {
        raw.strip_prefix("nats://").unwrap_or(raw)
    } else {
        raw
    };
    if addr.contains(['@', '/', '?', '#']) || addr.contains(char::is_whitespace) {
        return Err("leaf requires a plain loopback TCP address without credentials".into());
    }
    let (explicit, port) = crate::config::listen(addr).map_err(|_| "invalid leaf endpoint")?;
    let address = explicit
        .as_deref()
        .or(host)
        .ok_or("leaf remote requires host and port")?;
    let ip = if address == "localhost" {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        address.parse::<IpAddr>().map_err(|_| "invalid leaf IP")?
    };
    if !ip.is_loopback() || host.is_none() && port == 0 {
        return Err("leaf nodes require loopback and a nonzero remote port".into());
    }
    Ok(SocketAddr::new(ip, port))
}

fn plain(m: &Map) -> Res<()> {
    if let Some(cfg) = field(m, &["compression"]) {
        if boolean(cfg)? {
            return Err("leaf nodes do not support compression".into());
        }
    }
    if let Some(cfg) = field(m, &["account", "local_account"]) {
        if text(cfg)? != "$G" {
            return Err("leaf nodes support only the global account".into());
        }
    }
    Ok(())
}

pub fn configure(
    top: &Map,
    _cli: &[(String, String)],
    host: &str,
    max_payload: usize,
) -> Res<Option<LeafConfig>> {
    let Some(field_value) = field(top, &["leaf", "leafnodes"]) else {
        return Ok(None);
    };
    if top
        .keys()
        .filter(|s| s.eq_ignore_ascii_case("leaf") || s.eq_ignore_ascii_case("leafnodes"))
        .count()
        != 1
    {
        return Err("specify only one leaf block".into());
    }
    let m = object(field_value)?;
    check(
        m,
        &[
            "listen",
            "port",
            "host",
            "net",
            "addr",
            "compression",
            "remotes",
        ],
    )?;
    plain(m)?;
    let bind = field(m, &["listen"]);
    let port = field(m, &["port"]);
    if bind.is_some() && port.is_some() {
        return Err("specify only one leaf listener".into());
    }
    let host = field(m, &["host", "net", "addr"])
        .map(text)
        .transpose()?
        .unwrap_or_else(|| host.into());
    let listen = bind
        .or(port)
        .map(|v| endpoint(&text(v)?, Some(&host)))
        .transpose()?;
    let mut remotes = Vec::new();
    if let Some(value) = field(m, &["remotes"]) {
        for item in array(value)? {
            let r = object(item)?;
            check(
                r,
                &[
                    "url",
                    "urls",
                    "account",
                    "local_account",
                    "compression",
                    "ignore_discovered_servers",
                ],
            )?;
            plain(r)?;
            if let Some(value) = field(r, &["ignore_discovered_servers"]) {
                if !boolean(value)? {
                    return Err("leaf URL discovery is not supported".into());
                }
            }
            let mut urls = r
                .iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case("url") || k.eq_ignore_ascii_case("urls"));
            let (_, value) = urls.next().ok_or("leaf remote requires url")?;
            if urls.next().is_some() {
                return Err("specify only one leaf URL field".into());
            }
            for addr in strings(value)? {
                remotes.push(endpoint(&addr, None)?);
            }
        }
    }
    if usize::from(listen.is_some()) + remotes.len() != 1 {
        return Err("specify one leaf listener or one leaf remote, not both".into());
    }
    Ok(Some(LeafConfig {
        server_id: String::new(),
        server_name: String::new(),
        listen,
        remotes,
        max_payload,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nats_conf::Value as V;
    #[test]
    fn leaf_remote_and_listener() {
        let mut top = Map::new();
        let mut l = Map::new();
        l.insert("listen".into(), V::String("127.0.0.1:-1".into()));
        top.insert("leafnodes".into(), V::Map(l.clone()));
        let config = configure(&top, &[], "0.0.0.0", 1024).unwrap().unwrap();
        assert_eq!(config.listen.unwrap().port(), 0);
        let mut remote = Map::new();
        remote.insert("url".into(), V::String("nats://127.0.0.1:7422".into()));
        l.insert("remotes".into(), V::Array(vec![V::Map(remote.clone())]));
        top.insert("leafnodes".into(), V::Map(l.clone()));
        assert!(configure(&top, &[], "127.0.0.1", 1024).is_err());
        l.remove("listen");
        top.insert("leafnodes".into(), V::Map(l.clone()));
        let config = configure(&top, &[], "127.0.0.1", 1024).unwrap().unwrap();
        assert!(config.listen.is_none());
        assert_eq!(config.remotes[0].port(), 7422);
        remote.insert("account".into(), V::String("RED".into()));
        l.insert("remotes".into(), V::Array(vec![V::Map(remote)]));
        top.insert("leafnodes".into(), V::Map(l));
        assert!(configure(&top, &[], "127.0.0.1", 1024).is_err());
        for url in [
            "0.0.0.0:0",
            "nats://example:invalid@127.0.0.1:7422",
            "tls://127.0.0.1:7422",
            "ws://localhost:7422",
        ] {
            assert!(endpoint(url, None).is_err());
        }
    }
}
