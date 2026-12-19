// SPDX-License-Identifier: Apache-2.0
//! Preflight only, no enrollment or startup. Seeds are locators, never voters.
use super::*;
use std::{
    fs,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::fs::MetadataExt,
    path::{Component, Path},
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Candidate {
    // Only a shape match. Never select Local if pinned Plan::inspect fails.
    NeedsPinnedInspection,
    Local {
        store: PathBuf,
        client: SocketAddrV4,
        route: SocketAddrV4,
        peers: [SocketAddrV4; 2],
    },
}
fn id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}
fn numeric(raw: &str) -> Res<SocketAddrV4> {
    let raw = raw
        .strip_prefix("nats-route://")
        .or_else(|| raw.strip_prefix("nats://"))
        .unwrap_or(raw);
    let addr = raw
        .parse::<SocketAddrV4>()
        .map_err(|_| "numeric route required")?;
    if *addr.ip() != Ipv4Addr::LOCALHOST || addr.port() < 1024 {
        return Err("expected high IPv4 loopback port".into());
    }
    Ok(addr)
}
#[cfg(test)]
fn inspect(mut c: Config, cli: &[(String, String)], cwd: &Path) -> Res<Candidate> {
    c.apply(cli)?;
    inspect_effective(&mut c, cli, cwd)
}
pub(crate) fn inspect_effective(
    c: &mut Config,
    cli: &[(String, String)],
    cwd: &Path,
) -> Res<Candidate> {
    if crate::replica_ingress::validate_profile(c).is_ok() {
        c.validate_routed_replica()?;
        return Ok(Candidate::NeedsPinnedInspection);
    }
    c.validate_inner(true)?;
    let cluster = c.cluster.as_ref().ok_or("cluster required")?;
    let mut expected = Config::default().accounts;
    expected.get_mut(DEFAULT_ACCOUNT).unwrap().jetstream = true;
    // Disallow alternate CLI route spellings here. Normal route parsing folds
    // localhost and omitted hosts, which are not explicit enrollment locators.
    if cli
        .iter()
        .any(|(k, _)| !matches!(k.as_str(), "a" | "addr" | "host" | "net" | "p" | "port"))
        || !c.jetstream
        || c.sys.as_deref() != Some("$SYS")
        || c.auth.as_ref() != &Auth::default()
        || c.accounts != expected
        || c.default_js_domain.is_some()
        || c.monitor.is_some()
        || c.profile.is_some()
        || c.pid.is_some()
        || c.ports_dir.is_some()
        || c.log.file.is_some()
        || c.log.syslog
        || c.log.remote.is_some()
        || c.leaf.is_some()
        || c.gateway.is_some()
        || c.transports.ws.is_some()
        || c.transports.tls.is_some()
        || c.transports.mqtt.is_some()
        || c.route_options != nats_rust_routes::RouteOptions::default()
        || !id(&cluster.cluster_name)
        || !c.name.as_deref().is_some_and(id)
        || c.host != "127.0.0.1"
        || c.port < 1024
        || !cwd.is_absolute()
        || cwd.join(&c.store_dir) == cwd.join(Config::default().store_dir)
        || c.store_dir.file_name().is_none()
        || c.store_dir
            .components()
            .any(|p| matches!(p, Component::ParentDir | Component::CurDir))
        || c.store_dir.as_os_str().as_encoded_bytes().contains(&0)
    {
        return Err("unsupported local candidate".into());
    }
    let client = SocketAddrV4::new(Ipv4Addr::LOCALHOST, c.port);
    check(&c.extras, &["cluster"])?;
    let m = object(field(&c.extras, &["cluster"]).ok_or("cluster block required")?)?;
    check(m, &["name", "listen", "routes", "pool_size", "compression"])?;
    let route = numeric(&required(m, &["listen"])?)?;
    let seeds = strings(field(m, &["routes"]).ok_or("explicit routes required")?)?;
    let [a, b] = seeds.as_slice() else {
        return Err("two seed URLs required".into());
    };
    let peers = [numeric(a)?, numeric(b)?];
    let mut ports = [
        client.port(),
        route.port(),
        peers[0].port(),
        peers[1].port(),
    ];
    ports.sort_unstable();
    if ports.windows(2).any(|w| w[0] == w[1])
        || cluster.listen != std::net::SocketAddr::V4(route)
        || cluster.seeds != peers.map(std::net::SocketAddr::V4)
    {
        return Err("inconsistent or overlapping locators".into());
    }
    let config = cwd.join(
        c.config_file
            .as_deref()
            .ok_or("configuration file required")?,
    );
    let meta = fs::symlink_metadata(&config).map_err(|e| e.to_string())?;
    if !meta.is_file()
        || meta.nlink() != 1
        || config.canonicalize().map_err(|e| e.to_string())? != config
    {
        return Err("ambiguous configuration path".into());
    }
    for suffix in [".r3.seed", ".r3.seed.used", ".r3.seed.init", ".r3.json"] {
        let mut name = config.as_os_str().to_os_string();
        name.push(suffix);
        if !matches!(fs::symlink_metadata(name),Err(e) if e.kind()==ErrorKind::NotFound) {
            return Err("pinned files require pinned inspection".into());
        }
    }
    Ok(Candidate::Local {
        store: cwd.join(&c.store_dir),
        client,
        route,
        peers,
    })
}

#[cfg(test)]
pub(crate) fn fixture(dir: &Path, ports: [u16; 3]) -> (PathBuf, String) {
    let [r, a, b] = ports;
    let config = dir.join("parity.conf");
    let body = format!(
        r#"server_name: A
jetstream {{ store_dir: "store" }}
cluster {{
 name: triple
 listen: "127.0.0.1:{r}"
 routes: ["nats-route://127.0.0.1:{a}", "nats-route://127.0.0.1:{b}"]
 pool_size: -1
 compression: off
}}
"#
    );
    fs::write(&config, &body).unwrap();
    (config, body)
}
#[cfg(test)]
pub(crate) fn cli(port: u16) -> [(String, String); 2] {
    [
        ("a".into(), "127.0.0.1".into()),
        ("p".into(), port.to_string()),
    ]
}
#[cfg(test)]
fn load(path: &Path) -> Config {
    Config::load(path.to_str().unwrap()).unwrap()
}
#[test]
fn stock_shape_does_not_bind_or_change_broker_validation() {
    let root = tempfile::tempdir().unwrap();
    let cfgdir = tempfile::tempdir().unwrap();
    let listeners = [0; 4].map(|_| std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let [c, r, a, b] = listeners.each_ref().map(|s| s.local_addr().unwrap().port());
    let (file, body) = fixture(cfgdir.path(), [r, a, b]);
    let cfg = load(&file);
    let addr = |port| SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    assert_eq!(
        inspect(cfg.clone(), &cli(c), root.path()).unwrap(),
        Candidate::Local {
            store: root.path().join("store"),
            client: addr(c),
            route: addr(r),
            peers: [addr(a), addr(b)]
        }
    );
    let mut actual = cfg;
    actual.apply(&cli(c)).unwrap();
    assert!(actual.clone().validate().is_err());
    assert!(actual.validate_routed_replica().is_err());
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    assert_eq!(fs::read_dir(cfgdir.path()).unwrap().count(), 1);
    assert_eq!(fs::read_to_string(file).unwrap(), body);
}
#[test]
fn mixed_or_incomplete_pins_cannot_downgrade() {
    let dir = tempfile::tempdir().unwrap();
    let (file, body) = fixture(dir.path(), [49000, 49001, 49002]);
    for suffix in [".r3.json", ".r3.seed.used", ".r3.seed", ".r3.seed.init"] {
        let path = dir.path().join(format!("parity.conf{suffix}"));
        std::os::unix::fs::symlink("missing", &path).unwrap();
        assert!(inspect(load(&file), &cli(49003), dir.path()).is_err());
        assert!(path.is_symlink());
        fs::remove_file(path).unwrap();
    }
    let pinned = body
        .replace("store_dir: \"store\"", "store_dir: \"/synthetic\"")
        .replace("compression: off", "compression: off\n no_advertise: true");
    fs::write(
        &file,
        format!("{pinned}authorization {{ token: \"synthetic-config-test-0123456789\" }}\n"),
    )
    .unwrap();
    assert_eq!(
        inspect(load(&file), &cli(49003), dir.path()).unwrap(),
        Candidate::NeedsPinnedInspection
    );
    fs::write(&file, pinned).unwrap();
    assert!(inspect(load(&file), &cli(49003), dir.path()).is_err());
}
#[test]
fn fail_closed_on_unsupported_effective_settings() {
    let dir = tempfile::tempdir().unwrap();
    let (file, body) = fixture(dir.path(), [49000, 49001, 49002]);
    for altered in [
        body.replace("127.0.0.1:49001", "localhost:49001"),
        body.replace("127.0.0.1:49000", "localhost:49000"),
        body.replace("49001", "49002"),
        body.replace("49001", "80"),
        body.replace("49001", "49003"),
        body.replace("\"store\"", "\"../other\""),
        body.replace("store_dir: \"store\"", "enabled: true"),
        body.replace("A\n", "A.1\n"),
        body.clone() + "default_js_domain: {}\n",
        body.clone() + "http_port: 49004\n",
        body.clone() + "remote_syslog: \"udp://127.0.0.1:49004\"\n",
        body.clone() + "pid_file: \"nats.pid\"\n",
        body.clone() + "authorization {token: \"test-token\"}\n",
        body.clone() + "headers: false\n",
    ] {
        fs::write(&file, &altered).unwrap();
        assert!(
            Config::load(file.to_str().unwrap())
                .and_then(|c| inspect(c, &cli(49003), dir.path()))
                .is_err(),
            "accepted {altered}"
        );
    }
    fs::write(&file, body).unwrap();
    for (key, value) in [
        ("a", "0.0.0.0"),
        ("p", "49000"),
        (
            "routes",
            "nats-route://localhost:49001,nats-route://127.0.0.1:49002",
        ),
        ("auth", "example"),
    ] {
        let mut flags = cli(49003).to_vec();
        flags.push((key.into(), value.into()));
        assert!(inspect(load(&file), &flags, dir.path()).is_err());
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn real_test_argv_sees_ordered_overrides_once_and_never_launches() {
    let cwd = tempfile::tempdir().unwrap();
    let configs = tempfile::tempdir().unwrap();
    let held = [0; 4].map(|_| std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let [port, r, a, b] = held.each_ref().map(|s| s.local_addr().unwrap().port());
    let (file, text) = fixture(configs.path(), [r, a, b]);
    let argv = vec![
        "-a".to_owned(),
        "127.0.0.1".into(),
        "-p".into(),
        r.to_string(),
        format!("--port={port}"),
        "-c".into(),
        file.display().to_string(),
        "-t".into(),
    ];
    let mut calls = 0;
    let result = Config::parse_argv_with(argv.clone().into_iter(), |c, reload, raw| {
        calls += 1;
        assert!(!reload && c.log.cli && c.digest.is_some());
        assert_eq!(
            raw,
            &[
                ("a".to_owned(), "127.0.0.1".to_owned()),
                ("p".to_owned(), r.to_string()),
                ("port".to_owned(), port.to_string())
            ]
        );
        let addr = |p| SocketAddrV4::new(Ipv4Addr::LOCALHOST, p);
        assert_eq!(
            inspect_effective(c, raw, cwd.path())?,
            Candidate::Local {
                store: cwd.path().join("store"),
                client: addr(port),
                route: addr(r),
                peers: [addr(a), addr(b)]
            }
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(calls, 1);
    assert!(result.is_none());
    assert!(Config::parse_argv_with(argv.clone().into_iter(), |c, _, _| c.validate()).is_err());
    assert!(
        Config::parse_argv_with(argv.clone().into_iter(), |c, _, _| c
            .validate_routed_replica())
        .is_err()
    );
    let mut mixed = argv;
    mixed.push("--name=A".into());
    let mut seen = 0;
    assert!(Config::parse_argv_with(mixed.into_iter(), |c, _, raw| {
        seen += 1;
        assert_eq!(c.name.as_deref(), Some("A"));
        assert_eq!(raw.last().unwrap().0, "name");
        inspect_effective(c, raw, cwd.path()).map(|_| ())
    })
    .is_err());
    assert_eq!(seen, 1);
    assert_eq!(fs::read_dir(cwd.path()).unwrap().count(), 0);
    assert_eq!(fs::read_dir(configs.path()).unwrap().count(), 1);
    assert_eq!(fs::read_to_string(file).unwrap(), text);
    assert_eq!(
        held.each_ref().map(|s| s.local_addr().unwrap().port()),
        [port, r, a, b]
    );
}
