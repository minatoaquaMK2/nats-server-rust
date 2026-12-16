//! One pair of reciprocal local NATS gateway links in interest-only mode.
use crate::fields::{array, check, field, object, required, strings, text, Res};
use nats_conf::Map;
use nats_rust_routes::GatewayConfig;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

fn address(raw: &str, fallback: Option<&str>) -> Res<SocketAddr> {
    let raw = raw.trim();
    let addr = if fallback.is_some() {
        raw
    } else {
        raw.strip_prefix("nats://").unwrap_or(raw)
    };
    if addr.contains(['@', '/', '?', '#']) || addr.contains(char::is_whitespace) {
        return Err("gateway requires plain loopback TCP without credentials".into());
    }
    let (explicit, port) = crate::config::listen(addr).map_err(|_| "invalid gateway endpoint")?;
    let host = explicit
        .as_deref()
        .or(fallback)
        .ok_or("gateway URL requires host and port")?;
    let ip = if host == "localhost" {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        host.parse::<IpAddr>().map_err(|_| "invalid gateway IP")?
    };
    if !ip.is_loopback() || port < 1024 && !(port == 0 && fallback.is_some()) {
        return Err("gateways require loopback and unprivileged ports".into());
    }
    Ok(SocketAddr::new(ip, port))
}
fn name(m: &Map) -> Res<String> {
    let value = required(m, &["name"])?;
    if value.is_empty() || value.contains(char::is_whitespace) || value.contains('\0') {
        Err("invalid gateway name".into())
    } else {
        Ok(value)
    }
}

pub fn configure(
    top: &Map,
    _cli: &[(String, String)],
    host: &str,
    max_payload: usize,
) -> Res<Option<GatewayConfig>> {
    let Some(value) = field(top, &["gateway"]) else {
        return Ok(None);
    };
    let m = object(value)?;
    check(
        m,
        &["name", "listen", "host", "net", "addr", "port", "gateways"],
    )?;
    let local = name(m)?;
    let host = field(m, &["host", "net", "addr"])
        .map(text)
        .transpose()?
        .unwrap_or_else(|| host.into());
    let bind = field(m, &["listen"]);
    let port = field(m, &["port"]);
    if bind.is_some() && port.is_some() {
        return Err("specify only one gateway listener".into());
    }
    let listen = address(
        &text(
            bind.or(port)
                .ok_or("gateway requires an explicit listener")?,
        )?,
        Some(&host),
    )?;
    let mut remote = None;
    if let Some(entries) = field(m, &["gateways"]) {
        for entry in array(entries)? {
            let r = object(entry)?;
            check(r, &["name", "url", "urls"])?;
            let peer = name(r)?;
            if peer == local {
                return Err("gateway names must differ".into());
            }
            let mut fields = r
                .iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case("url") || k.eq_ignore_ascii_case("urls"));
            let urls = strings(fields.next().ok_or("gateway requires a remote URL")?.1)?;
            if remote.is_some() || fields.next().is_some() || urls.len() != 1 {
                return Err("only one gateway pair and one remote URL are supported".into());
            }
            let addr = address(&urls[0], None)?;
            if addr == listen {
                return Err("gateway cannot point at its own listener".into());
            }
            remote = Some((peer, addr));
        }
    }
    Ok(Some(GatewayConfig {
        server_id: String::new(),
        server_name: String::new(),
        name: local,
        listen,
        remote,
        max_payload,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nats_conf::Value as V;
    #[test]
    fn gateway_config_typed_and_local() {
        let mut top = Map::new();
        let mut m = Map::new();
        m.insert("name".into(), V::String("A".into()));
        m.insert("listen".into(), V::String("127.0.0.1:7222".into()));
        let mut peer = Map::new();
        peer.insert("name".into(), V::String("B".into()));
        peer.insert(
            "urls".into(),
            V::Array(vec![V::String("nats://127.0.0.1:7223".into())]),
        );
        m.insert("gateways".into(), V::Array(vec![V::Map(peer.clone())]));
        top.insert("gateway".into(), V::Map(m.clone()));
        let opt = configure(&top, &[], "0.0.0.0", 123).unwrap().unwrap();
        assert_eq!(opt.name, "A");
        assert_eq!(opt.remote.unwrap().1.port(), 7223);
        m.insert(
            "gateways".into(),
            V::Array(vec![V::Map(peer.clone()), V::Map(peer)]),
        );
        top.insert("gateway".into(), V::Map(m.clone()));
        assert!(configure(&top, &[], "127.0.0.1", 123).is_err());
        for url in [
            "0.0.0.0:7222",
            "nats://user:test@127.0.0.1:7222",
            "tls://127.0.0.1:7222",
            "[::1]:0",
        ] {
            assert!(address(url, None).is_err());
        }
    }
}
