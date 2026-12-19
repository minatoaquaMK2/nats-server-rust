// SPDX-License-Identifier: Apache-2.0
//! Numeric private addresses are a separate, closed deployment profile.
//! A shape match is never a grant of membership.
use super::*;
use nats_rust_routes::{RouteOptions, ServerConfig};
use nats_rust_transports::PeerTls;
use std::{fs, net::SocketAddrV4, os::unix::fs::MetadataExt};

#[derive(Clone)]
pub(crate) struct Profile {
    pub(crate) tls: PeerTls,
    pub(crate) discover_clients: bool,
}

pub(super) fn requested(top: &Map) -> bool {
    field(top, &["cluster"])
        .and_then(|v| object(v).ok())
        .and_then(|m| field(m, &["tls"]))
        .is_some()
}

fn block<'a>(top: &'a Map, name: &str) -> Res<&'a Map> {
    object(field(top, &[name]).ok_or_else(|| format!("missing {name}"))?)
}

pub(super) fn check_shape(m: &Map) -> Res<()> {
    check(
        m,
        &[
            "server_name",
            "listen",
            "client_advertise",
            "authorization",
            "jetstream",
            "tls",
            "cluster",
        ],
    )?;
    check(block(m, "authorization")?, &["token"])?;
    let js = block(m, "jetstream")?;
    check(js, &["store_dir"])?;
    if !PathBuf::from(required(js, &["store_dir"])?).is_absolute() {
        return Err("private R3 requires an explicit absolute store_dir".into());
    }
    endpoint(&required(m, &["listen"])?)?;
    Ok(())
}

fn endpoint(raw: &str) -> Res<SocketAddrV4> {
    let addr = raw
        .parse::<SocketAddrV4>()
        .map_err(|_| "expected a numeric IPv4 endpoint")?;
    if addr.port() < 1024 || !addr.ip().is_private() || addr.to_string() != raw {
        return Err(
            "fixed routes require explicit private IPv4 addresses and ports >= 1024".into(),
        );
    }
    Ok(addr)
}

fn material(client: &Map, route: &Map, field: &str) -> Res<PathBuf> {
    let path = PathBuf::from(required(client, &[field])?);
    let meta = fs::symlink_metadata(&path).map_err(|e| e.to_string())?;
    if !path.is_absolute()
        || path != PathBuf::from(required(route, &[field])?)
        || path.canonicalize().map_err(|e| e.to_string())? != path
        || !meta.is_file()
        || meta.nlink() != 1
        || meta.len() > 1024 * 1024
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
    {
        return Err(
            "private TLS files must be identical for both listeners, regular and owner-only".into(),
        );
    }
    Ok(path)
}

pub(super) fn configure(c: &mut Config, cli: &[(String, String)]) -> Res<()> {
    if !cli.is_empty()
        || !c.jetstream
        || c.config_file.is_none()
        || c.auth
            .token
            .as_ref()
            .is_none_or(|t| t.len() < 32 || !t.bytes().all(|v| v.is_ascii_graphic()))
    {
        return Err(
            "private R3 requires -c, JetStream and an explicit strong token without overrides"
                .into(),
        );
    }
    let m = block(&c.extras, "cluster")?;
    check(
        m,
        &[
            "name",
            "listen",
            "routes",
            "pool_size",
            "compression",
            "no_advertise",
            "tls",
        ],
    )?;
    let addr = endpoint(&required(m, &["listen"])?)?;
    let urls = strings(field(m, &["routes"]).ok_or("two route URLs required")?)?;
    let [a, b] = urls.as_slice() else {
        return Err("two route URLs required".into());
    };
    let seed = |url: &str| {
        endpoint(
            url.strip_prefix("nats-route://")
                .ok_or("expected nats-route URL")?,
        )
    };
    let (a, b) = (seed(a)?, seed(b)?);
    // Publishing a private client endpoint (including in the plaintext
    // greeting) requires both switches. No aliases, NAT or route endpoints.
    let discover_clients = !boolean(field(m, &["no_advertise"]).ok_or("missing no_advertise")?)?;
    if discover_clients || field(&c.extras, &["client_advertise"]).is_some() {
        let client = endpoint(&required(&c.extras, &["client_advertise"])?)?;
        if client.ip() != addr.ip() || client.port() != c.port {
            return Err("private client_advertise must exactly match the client listener".into());
        }
    }
    if c.host != addr.ip().to_string()
        || c.port == addr.port()
        || c.port < 1024
        || a.ip() == b.ip()
        || a.ip() == addr.ip()
        || b.ip() == addr.ip()
        || required(m, &["pool_size"])? != "-1"
        || boolean(field(m, &["compression"]).ok_or("missing compression")?)?
    {
        return Err("private R3 requires three distinct hosts, no pooling or compression".into());
    }
    let client = block(&c.extras, "tls")?;
    let route = block(m, "tls")?;
    check(client, &["cert_file", "key_file", "ca_file", "min_version"])?;
    check(
        route,
        &["cert_file", "key_file", "ca_file", "min_version", "verify"],
    )?;
    if !boolean(field(route, &["verify"]).ok_or("missing cluster.tls.verify")?)?
        || required(client, &["min_version"])? != "1.3"
        || required(route, &["min_version"])? != "1.3"
    {
        return Err("TLS 1.3 and mandatory peer verification required".into());
    }
    let (peer, tls) = PeerTls::load(
        *addr.ip(),
        &material(client, route, "cert_file")?,
        &material(client, route, "key_file")?,
        &material(client, route, "ca_file")?,
    )
    .map_err(|e| e.to_string())?;
    c.cluster = Some(ServerConfig {
        cluster_name: required(m, &["name"])?,
        server_id: String::new(),
        server_name: String::new(),
        listen: addr.into(),
        seeds: vec![a.into(), b.into()],
        max_payload: c.max_payload,
    });
    c.route_options = RouteOptions {
        no_advertise: true,
        ..Default::default()
    };
    c.transports.tls = Some(tls);
    c.private_routes = Some(Profile {
        tls: peer,
        discover_clients,
    });
    Ok(())
}
