// SPDX-License-Identifier: Apache-2.0
//! Three pre-provisioned voters. The operator distributes the same public
//! deployment to each host and only the local private keys to that voter.
use super::{
    build, durable, roster, ControlPins, KeyPair, Manifest, Member, PeerMap, Prepared, Result,
    ServerConfig,
};
use nats_local_owner_catalog::pinned::{Deployment, Lease, Plan};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io,
    net::{SocketAddr, SocketAddrV4},
    path::Path,
    sync::Arc,
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Roster {
    version: u8,
    cluster: String,
    members: [Host; 3],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Host {
    name: String,
    listen: SocketAddrV4,
    client: SocketAddrV4,
    key: String,
    cert_sha256: String,
}

type Certificates = BTreeMap<SocketAddr, [u8; 32]>;
type Clients = BTreeMap<SocketAddr, SocketAddr>;

fn digest(hex: &str) -> Result<[u8; 32]> {
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    {
        return Err("expected lowercase SHA-256 of a DER certificate".into());
    }
    let mut value = [0; 32];
    for (i, byte) in value.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)?;
    }
    if value == [0; 32] {
        return Err("empty certificate pin".into());
    }
    Ok(value)
}

impl Roster {
    fn verify(
        mut self,
        key: KeyPair,
        name: &str,
        client: SocketAddr,
        config: &ServerConfig,
        leaf: [u8; 32],
    ) -> Result<(PeerMap, ControlPins, Certificates)> {
        if self.version != 3 {
            return Err("private routes require deployment manifest version 3".into());
        }
        self.members.sort_by(|a, b| a.name.cmp(&b.name));
        let mut ips = BTreeSet::new();
        let mut certs = Certificates::new();
        for host in &self.members {
            let pin = digest(&host.cert_sha256)?;
            if !host.listen.ip().is_private()
                || host.client.ip() != host.listen.ip()
                || host.client.port() < 1024
                || host.client == host.listen
                || !ips.insert(*host.listen.ip())
                || certs.values().any(|p| *p == pin)
                || (host.name == name && (pin != leaf || client != SocketAddr::V4(host.client)))
            {
                return Err("private deployment address or certificate mismatch".into());
            }
            certs.insert(host.listen.into(), pin);
        }
        // A digest binds client and route addresses, all six keys and the
        // cluster name into both the handshake and every disk generation.
        let group = format!(
            "{}{:x}",
            durable::checkpoint::PRIVATE,
            Sha256::digest(serde_json::to_vec(&self)?)
        );
        let manifest = Manifest {
            version: self.version,
            cluster: self.cluster,
            members: self.members.map(|h| Member {
                name: h.name,
                key: h.key,
                listen: h.listen.into(),
            }),
        };
        let (map, pins) = roster(manifest, group, Arc::new(key), name, client, config)?;
        Ok((map, pins, certs))
    }
}

struct Disk(Lease, Arc<KeyPair>);

impl durable::Directory for Disk {
    fn path(&self) -> io::Result<&Path> {
        self.0.path()
    }
    fn file(&self) -> &File {
        self.0.directory()
    }
    fn replace(&self, parts: [&[u8]; 4]) -> io::Result<bool> {
        self.0.replace_image(&self.1, parts)
    }
    fn check_fresh(&self) -> io::Result<()> {
        self.0.check_fresh()
    }
}

pub struct PrivatePlan {
    map: PeerMap,
    pins: ControlPins,
    disk: Plan,
    certs: Certificates,
    clients: Clients,
}

impl PrivatePlan {
    pub fn inspect(
        config: &Path,
        name: &str,
        client: SocketAddr,
        store: &Path,
        cluster: &ServerConfig,
        leaf: [u8; 32],
    ) -> Result<Self> {
        let config = std::env::current_dir()?.join(config);
        let deployment = Deployment::inspect(&config, store)?;
        let key =
            KeyPair::from_seed(deployment.seed()?.trim()).map_err(|_| "invalid server seed")?;
        let roster: Roster = serde_json::from_slice(deployment.manifest())?;
        // Project the very same roster verified below. Never reconstruct a
        // client port from a seed, or re-read the deployment after claiming it.
        let clients = roster
            .members
            .iter()
            .map(|h| (h.listen.into(), h.client.into()))
            .collect();
        let (map, pins, certs) = roster.verify(key, name, client, cluster, leaf)?;
        let disk = deployment.bind(&pins.own.public_key(), &map.group)?;
        if !disk.fresh() {
            durable::Image::initialized(store, map.local, &map.group)?
                .verify_roster(&map.members)?;
        }
        Ok(Self {
            map,
            pins,
            disk,
            certs,
            clients,
        })
    }

    pub fn certificates(&self) -> Certificates {
        self.certs.clone()
    }

    pub fn client_endpoints(&self) -> Clients {
        self.clients.clone()
    }

    pub async fn open(self) -> Result<(Prepared, ControlPins)> {
        let Self {
            map, pins, disk, ..
        } = self;
        let fresh = disk.fresh();
        let key = pins.own.clone();
        let (local, group, members) = (map.local, map.group.clone(), map.members.clone());
        let log = tokio::task::spawn_blocking(move || {
            let lease = disk.claim()?;
            if !fresh {
                durable::Image::initialized(lease.path()?, local, &group)?
                    .verify_roster(&members)?;
            }
            durable::Store::open_locked(Disk(lease, key), local, &group, fresh, || Ok(()))
        })
        .await??;
        Ok((build(map, log, fresh).await?, pins))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn fixture() -> (Value, ServerConfig, KeyPair) {
        let keys = [(); 3].map(|_| KeyPair::new_server());
        let members: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                let ip = format!("10.77.0.{}", 11 * (i + 1));
                json!({"name":(["A","B","C"][i]),"listen":format!("{ip}:6222"),
                   "client":format!("{ip}:4222"),"key":key.public_key(),
                   "cert_sha256":format!("{:02x}",i+1).repeat(32)})
            })
            .collect();
        let cfg = ServerConfig {
            server_id: String::new(),
            server_name: String::new(),
            cluster_name: "triple".into(),
            listen: "10.77.0.11:6222".parse().unwrap(),
            seeds: vec![
                "10.77.0.22:6222".parse().unwrap(),
                "10.77.0.33:6222".parse().unwrap(),
            ],
            max_payload: 1024,
        };
        let [key, _, _] = keys;
        (
            json!({"version":3,"cluster":"triple","members":members}),
            cfg,
            key,
        )
    }

    fn verify(value: &Value, cfg: &ServerConfig, key: &KeyPair) -> Result<String> {
        let r: Roster = serde_json::from_value(value.clone())?;
        let (map, pins, certs) = r.verify(
            KeyPair::from_seed(&key.seed()?)?,
            "A",
            "10.77.0.11:4222".parse()?,
            cfg,
            [1; 32],
        )?;
        assert_eq!(map.local, 1);
        assert_eq!(pins.group, map.group);
        assert_eq!(map.members[&1].addr, cfg.listen.to_string());
        assert_eq!(certs[&cfg.listen], [1; 32]);
        Ok(pins.group)
    }

    #[test]
    fn canonical_identity_binds_every_host_and_both_endpoints() {
        let (mut v, mut cfg, key) = fixture();
        let group = verify(&v, &cfg, &key).unwrap();
        cfg.seeds.reverse();
        v["members"].as_array_mut().unwrap().reverse();
        assert_eq!(verify(&v, &cfg, &key).unwrap(), group);
        for (field, value) in [
            ("client", json!("10.77.0.33:4223")),
            ("key", json!(KeyPair::new_server().public_key())),
            ("cert_sha256", json!("ff".repeat(32))),
        ] {
            let mut changed = v.clone();
            changed["members"][0][field] = value;
            assert_ne!(verify(&changed, &cfg, &key).unwrap(), group);
        }
        assert!(verify(&v, &cfg, &KeyPair::new_server()).is_err());
        cfg.seeds[0] = "10.77.0.44:6222".parse().unwrap();
        assert!(verify(&v, &cfg, &key).is_err());
    }

    #[test]
    fn pinned_inspection_rejects_ambiguous_downgraded_or_foreign_credentials() {
        let (v, cfg, key) = fixture();
        for field in ["name", "listen", "client", "key", "cert_sha256"] {
            let mut duplicate = v.clone();
            duplicate["members"][1][field] = duplicate["members"][0][field].clone();
            assert!(verify(&duplicate, &cfg, &key).is_err(), "{field}");
        }
        for (field, value) in [
            ("client", json!("10.77.0.11:4223")),
            ("listen", json!("127.0.0.1:6222")),
            ("unrecognized", json!(true)),
            ("cert_sha256", json!("00".repeat(32))),
            ("cert_sha256", json!("ff".repeat(32))),
            ("cert_sha256", json!("0f")),
            ("cert_sha256", json!("GG".repeat(32))),
        ] {
            let mut changed = v.clone();
            changed["members"][0][field] = value;
            assert!(verify(&changed, &cfg, &key).is_err(), "{field}");
        }
        let mut changed = v.clone();
        changed["version"] = json!(2);
        assert!(verify(&changed, &cfg, &key).is_err());
        assert!(serde_json::from_value::<Manifest>(changed).is_err());
        let mut bad = v;
        bad["members"].as_array_mut().unwrap().pop();
        assert!(verify(&bad, &cfg, &key).is_err());
    }
}
