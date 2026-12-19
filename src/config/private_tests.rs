// SPDX-License-Identifier: Apache-2.0
//! Exercise classification directly, before any key claim, socket or process.
use super::{
    local_candidate::{inspect_effective, Candidate},
    Config,
};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::{fs, os::unix::fs::PermissionsExt, path::Path};

fn fixture(dir: &Path) -> String {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::default();
    ca.distinguished_name.push(DnType::CommonName, "fixture");
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let root = ca.self_signed(&ca_key).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["10.77.0.11".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &Issuer::new(ca, ca_key))
        .unwrap();
    for (file, data) in [
        ("ca.pem", root.pem()),
        ("cert.pem", leaf.pem()),
        ("key.pem", leaf_key.serialize_pem()),
    ] {
        fs::write(dir.join(file), data).unwrap();
        fs::set_permissions(dir.join(file), fs::Permissions::from_mode(0o600)).unwrap();
    }
    let root = dir.display();
    let tls = format!(
        r#"cert_file: "{root}/cert.pem", key_file: "{root}/key.pem", ca_file: "{root}/ca.pem", min_version: "1.3""#
    );
    format!(
        r#"server_name: A
listen: "10.77.0.11:4222"
authorization {{ token: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef" }}
jetstream {{ store_dir: "{root}/store" }}
tls {{ {tls} }}
cluster {{
 name: triple
 listen: "10.77.0.11:6222"
 routes: ["nats-route://10.77.0.22:6222", "nats-route://10.77.0.33:6222"]
 pool_size: -1
 no_advertise: true
 compression: off
 tls {{ {tls}, verify: true }}
}}"#
    )
}

fn classify(body: &str, dir: &Path, cli: &[(String, String)]) -> Result<Candidate, String> {
    let mut cfg = Config::from_map(&nats_conf::parse(body).unwrap())?;
    cfg.config_file = Some(dir.join("server.conf").display().to_string());
    cfg.apply(cli)?;
    assert!(
        cfg.clone().validate().is_err(),
        "must not enter ordinary broker"
    );
    inspect_effective(&mut cfg, cli, dir)
}

#[test]
fn private_routes_require_pinned_inspection() {
    let dir = tempfile::tempdir().unwrap();
    let text = fixture(dir.path());
    assert_eq!(
        classify(&text, dir.path(), &[]),
        Ok(Candidate::NeedsPinnedInspection)
    );
    assert!(!dir.path().join("store").exists());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 3);
}

#[test]
fn private_routes_reject_downgrade_and_ambiguous_listeners() {
    let dir = tempfile::tempdir().unwrap();
    let body = fixture(dir.path());
    for (before, after) in [
        ("10.77.0.11:4222", "0.0.0.0:4222"),
        ("10.77.0.11:4222", "10.77.0.11:6222"),
        ("10.77.0.11:4222", "10.77.0.22:4222"),
        ("10.77.0.11", "10.77.0.55"),
        ("10.77.0.33", "10.77.0.22"),
        ("10.77.0.33", "192.0.2.2"),
        ("10.77.0.33", "127.0.0.1"),
        ("10.77.0.33", "node.example"),
        ("verify: true", "verify: false"),
        ("min_version: \"1.3\"", "min_version: \"1.2\""),
        ("pool_size: -1", "pool_size: 1"),
        ("no_advertise: true", "no_advertise: false"),
        ("compression: off", "compression: auto"),
        ("0123456789abcdef".repeat(4).as_str(), "short"),
    ] {
        let changed = body.replace(before, after);
        assert_ne!(body, changed);
        assert!(
            classify(&changed, dir.path(), &[]).is_err(),
            "{before} => {after}"
        );
    }
    for i in [0, 1] {
        let mut lines: Vec<_> = body.lines().collect();
        lines.remove(if i == 0 { 4 } else { 11 });
        assert!(classify(&lines.join("\n"), dir.path(), &[]).is_err());
    }
    assert!(classify(&body, dir.path(), &[("port".into(), "4223".into())]).is_err());
}
#[test]
fn private_routes_reject_duplicate_definitions_even_before_an_override() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.conf");
    let text = fixture(dir.path());
    for ambiguous in [
        text.replace("pool_size: -1", "pool_size: 1, pool_size: -1"),
        text.replace("verify: true", "verify: false, verify: true"),
        format!("{text}\ncluster {{ name: local }}"),
        format!("listen: \"0.0.0.0:4222\"\n{text}"),
    ] {
        fs::write(&path, ambiguous).unwrap();
        let Err(error) = Config::load(path.to_str().unwrap()) else {
            panic!("private field override accepted")
        };
        assert!(error.contains("duplicate configuration"), "{error}");
    }
    fs::write(&path, "port: 1234\nport: 2345\n").unwrap();
    assert_eq!(Config::load(path.to_str().unwrap()).unwrap().port, 2345);
}
#[test]
fn private_routes_need_an_explicit_per_voter_store() {
    let dir = tempfile::tempdir().unwrap();
    let text = fixture(dir.path());
    let setting = format!("store_dir: \"{}/store\"", dir.path().display());
    let omitted = text.replace(&setting, "");
    assert_ne!(text, omitted);
    assert!(
        classify(&omitted, dir.path(), &[]).is_err(),
        "implicit temporary disk accepted"
    );
    assert!(classify(
        &text.replace(&setting, "store_dir: relative"),
        dir.path(),
        &[]
    )
    .is_err());
}
#[test]
fn private_routes_marker_only_selects_a_server_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.conf");
    fs::write(
        &path,
        "other { cluster { tls: true } }\nport: 1234\nport: 2345\n",
    )
    .unwrap();
    assert!(
        nats_conf::parse_file_with_unique_keys_if_any(&path, &["cluster.tls"]).is_ok(),
        "nested unrelated map changed ordinary override semantics"
    );
    fs::write(
        dir.path().join("peers.conf"),
        "cluster { tls { verify: true } }\n",
    )
    .unwrap();
    fs::write(&path, "include peers.conf\ncluster { name: local }\n").unwrap();
    assert!(nats_conf::parse_file_with_unique_keys_if_any(&path, &["cluster.tls"]).is_err());
}
#[test]
fn client_discovery_requires_an_explicit_exact_private_client_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let hidden = fixture(dir.path());
    let visible = hidden.replace("no_advertise: true", "no_advertise: false");
    let opt = |body: &str, addr: &str| format!("{body}\nclient_advertise: \"{addr}\"\n");
    let local = "10.77.0.11:4222";
    for (body, enabled) in [(&visible, true), (&hidden, false)] {
        let mut config = Config::from_map(&nats_conf::parse(&opt(body, local)).unwrap()).unwrap();
        config.config_file = Some(dir.path().join("server.conf").display().to_string());
        config.apply(&[]).unwrap();
        assert_eq!(config.private_routes.unwrap().discover_clients, enabled);
        assert!(config.route_options.no_advertise);
        assert!(config.route_options.client_advertise.is_none());
        assert_eq!(
            classify(&opt(body, local), dir.path(), &[]),
            Ok(Candidate::NeedsPinnedInspection)
        );
        for wrong in [
            "10.77.0.11:6222",
            "10.77.0.11:4223",
            "10.77.0.22:4222",
            "0.0.0.0:4222",
            "127.0.0.1:4222",
            "node.test:4222",
            "10.77.0.11",
            "10.77.0.11:04222",
            "tls://10.77.0.11:4222",
        ] {
            assert!(
                classify(&opt(body, wrong), dir.path(), &[]).is_err(),
                "{wrong}"
            );
        }
    }
    let config = opt(&visible, local);
    for body in [
        visible,
        config.replace("no_advertise: false", ""),
        config.replace("verify: true", "verify: false"),
        config.replace("min_version: \"1.3\"", "min_version: \"1.2\""),
        config.replace(
            "pool_size: -1",
            "pool_size: -1, advertise: \"10.77.0.11:6222\"",
        ),
    ] {
        assert!(classify(&body, dir.path(), &[]).is_err());
    }
    assert!(classify(
        &config,
        dir.path(),
        &[("client_advertise".into(), local.into())]
    )
    .is_err());
    assert!(!dir.path().join("store").exists());
}
