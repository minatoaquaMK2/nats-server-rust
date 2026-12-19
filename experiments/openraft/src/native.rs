// SPDX-License-Identifier: Apache-2.0
//! Broker-independent assembly of the bounded, authenticated, three-voter
//! native backend. This module has no CLI or dependency on the server crate.
#[path = "r3/durable.rs"]
mod durable;
#[path = "r3/transport.rs"]
mod transport;

#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
mod enrolled;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
mod private;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub use private::PrivatePlan;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub(crate) mod compaction;
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
pub use enrolled::{inspect_local, open_local};

use crate::{Kind, Machine};
use nats_rust_jetstream::replica::{Command, IngressReply};
use nats_rust_routes::{ControlChannel, ControlMember, ControlPins, ServerConfig};
use nkeys::{KeyPair, KeyPairType};
use openraft::{
    storage::{RaftLogStorage, RaftStateMachine},
    BasicNode, Config, Raft,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use transport::{route_rpc::Bus, PeerMap, Scope};

type Server = Raft<Kind, Machine>;
type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u8,
    cluster: String,
    members: [Member; 3],
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    name: String,
    listen: SocketAddr,
    key: String,
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

fn require_private(path: &Path, directory: bool) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = fs::symlink_metadata(path)?;
        if (directory && !meta.is_dir())
            || (!directory && !meta.is_file())
            || meta.permissions().mode() & 0o077 != 0
        {
            return Err("expected a private regular deployment file or directory".into());
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (path, directory);
        Err("native replicated JetStream currently requires Unix".into())
    }
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

// IDs always follow server-name order, never seed order. The two parsers
// authorize disjoint address families and disk namespaces before coming here.
fn roster(
    pins: Manifest,
    group: String,
    key: Arc<KeyPair>,
    name: &str,
    client: SocketAddr,
    cluster: &ServerConfig,
) -> Result<(PeerMap, ControlPins)> {
    if pins.cluster != cluster.cluster_name || !identifier(&pins.cluster) {
        return Err("invalid or mismatched R3 group".into());
    }
    let mut endpoints = BTreeSet::new();
    let mut keys = BTreeSet::new();
    let mut names = BTreeMap::new();
    let mut trusted = BTreeMap::new();
    let mut members = BTreeMap::new();
    let mut voter = None;
    for (index, p) in pins.members.iter().enumerate() {
        let id = index as u64 + 1;
        let public =
            KeyPair::from_public_key(&p.key).map_err(|_| "invalid pinned server key")?;
        if !identifier(&p.name)
            || names.values().any(|n| n == &p.name)
            || public.key_pair_type() != KeyPairType::Server
            || public.public_key() != p.key
            || !keys.insert(p.key.clone())
            || !endpoints.insert(p.listen)
            || !match pins.version {
                2 => p.listen.ip().is_loopback(),
                #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
                3 => matches!(p.listen.ip(), std::net::IpAddr::V4(ip) if ip.is_private()),
                _ => false,
            }
            || p.listen.port() < 1024
            || p.listen == client
        {
            return Err("invalid or non-unique pinned voter".into());
        }
        if p.name == name && p.listen == cluster.listen && key.public_key() == p.key {
            voter = Some(id);
        }
        names.insert(id, p.name.clone());
        trusted.insert(id, public);
        members.insert(id, BasicNode::new(p.listen.to_string()));
    }
    let local = voter.ok_or("node identity does not match deployment manifest")?;
    endpoints.remove(&cluster.listen);
    if cluster.seeds.len() != 2
        || cluster.seeds.iter().copied().collect::<BTreeSet<_>>() != endpoints
    {
        return Err("fixed routes must connect both explicitly provisioned peers".into());
    }
    let control = ControlPins {
        own: key.clone(),
        group: group.clone(),
        members: pins.members.map(|p| ControlMember {
            name: p.name,
            listen: p.listen,
            server_id: p.key,
        }),
    };
    let map = PeerMap {
        local,
        group,
        trusted: Arc::new(trusted),
        #[cfg(any(test, feature = "lab-rpc"))]
        own: key,
        members: Arc::new(members),
        scope: Some(Arc::new(Scope {
            cluster: pins.cluster,
            stream: None,
            names,
        })),
        forward: true,
        routed: Some(Arc::new(Bus::default())),
    };
    Ok((map, control))
}

pub struct Plan {
    map: PeerMap,
    pins: ControlPins,
    root: PathBuf,
    marker: PathBuf,
    identity: Vec<u8>,
    fresh: bool,
}

impl Plan {
    /// Only parse and validate. In particular -t cannot claim a voter key,
    /// create a store, take an exclusive lock, or bind any socket.
    pub fn inspect(
        config: &Path,
        name: &str,
        client: SocketAddr,
        store: &Path,
        cluster: &ServerConfig,
    ) -> Result<Self> {
        require_private(config, false)?;
        require_private(store, true)?;
        let prefix = config.canonicalize()?;
        let seed = sibling(&prefix, ".r3.seed");
        let manifest = sibling(&prefix, ".r3.json");
        require_private(&seed, false)?;
        require_private(&manifest, false)?;
        if fs::metadata(&manifest)?.len() > 16 * 1024 || fs::metadata(&seed)?.len() > 256 {
            return Err("invalid deployment file length".into());
        }
        let mut pins: Manifest = serde_json::from_slice(&fs::read(&manifest)?)?;
        if pins.version != 2 {
            return Err("native catalog requires deployment manifest version 2".into());
        }
        pins.members.sort_by(|a, b| a.name.cmp(&b.name));
        let group = format!("full-v1:native-v2:{}", serde_json::to_string(&pins)?);
        let key = Arc::new(
            KeyPair::from_seed(fs::read_to_string(&seed)?.trim())
                .map_err(|_| "invalid local signing key")?,
        );
        let (map, control) = roster(pins, group, key, name, client, cluster)?;
        let local = map.local;
        let marker = sibling(&seed, ".used");
        let root = store.canonicalize()?;
        let identity = serde_json::to_vec(&(local, &map.group, &root))?;
        let fresh = !present(&marker)?;
        if fresh {
            if fs::read_dir(&root)?.next().transpose()?.is_some() {
                return Err("first start requires a new, empty store".into());
            }
        } else {
            require_private(&marker, false)?;
            require_private(&root.join("raft.full"), false)?;
            if fs::metadata(&marker)?.len() != identity.len() as u64
                || fs::read(&marker)? != identity
            {
                return Err("existing voter identity, deployment or directory changed".into());
            }
        }
        Ok(Self {
            map,
            pins: control,
            root,
            marker,
            identity,
            fresh,
        })
    }

    /// OpenRaft's build replays the committed local image *before* listeners.
    /// A missing image for a used identity is never an invitation to bootstrap.
    pub async fn open(self) -> Result<(Prepared, ControlPins)> {
        let Self {
            map,
            pins,
            root,
            marker,
            identity,
            fresh,
        } = self;
        let log = if fresh {
            durable::Store::open_claiming(&root, map.local, &map.group, true, || {
                let mut options = fs::OpenOptions::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.mode(0o600);
                }
                let mut key = options.create_new(true).write(true).open(&marker)?;
                key.write_all(&identity)?;
                key.sync_all()?;
                let parent = marker
                    .parent()
                    .ok_or_else(|| io::Error::other("missing deployment directory"))?;
                fs::File::open(parent)?.sync_all()
            })?
        } else {
            durable::Store::open(&root, map.local, &map.group, false)?
        };
        Ok((build(map, log, fresh).await?, pins))
    }
}

async fn build(map: PeerMap, mut log: durable::Store, fresh: bool) -> Result<Prepared> {
    let committed = log.read_committed().await?;
    let mut machine = Machine::catalog();
    let cfg = Config {
        heartbeat_interval: 150,
        election_timeout_min: 850,
        election_timeout_max: 1450,
        enable_pre_vote: Some(true),
        snapshot_policy: openraft::SnapshotPolicy::Never,
        ..Config::default()
    };
    #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
    let cfg = if durable::checkpoint::supported(&map.group) {
        compaction::Binding::attach(&map, &mut log, &mut machine).await?;
        Config {
            snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(durable::checkpoint::LOG_TRIGGER),
            max_in_snapshot_log_to_keep: 0,
            purge_batch_size: 1,
            max_payload_entries: 1,
            install_snapshot_timeout: 8000,
            ..cfg
        }
    } else {
        cfg
    };
    let node = Server::build(
        map.local,
        Arc::new(cfg.validate()?),
        map.clone(),
        log,
        machine.clone(),
    )
    .await?;
    if !fresh {
        let (applied, members) = machine.applied_state().await?;
        if applied.is_none()
            || applied != committed
            || !members.voter_ids().eq(map.members.keys().copied())
        {
            return Err("local replay does not cover committed group".into());
        }
        let mut record = machine.catalog_startup_evidence().await?;
        record["committed"] = serde_json::to_value(committed)?;
        if let Some(snap) = machine.get_current_snapshot().await? {
            record["snapshot"] = serde_json::to_value(snap.meta.last_log_id)?;
        }
        // The sealed deployment, not a user request path, owns diagnostics.
        println!("{record}");
        io::stdout().flush()?;
    }
    if durable::checkpoint::supported(&map.group) {
        eprintln!("EXPERIMENTAL: enrolled R3, bounded snapshots, 4096 trailing entries / 16 MiB image");
    } else {
        eprintln!("EXPERIMENTAL: fixed authenticated three-voter native R3, max 4096 log entries / 16 MiB, no compaction");
    }
    Ok(Prepared {
        node,
        map,
        machine,
        fresh,
    })
}

#[derive(Clone)]
pub struct Client {
    node: Server,
    map: PeerMap,
    machine: Machine,
}
impl Client {
    /// Called only for an orderly CLI termination while the route bus is live.
    pub async fn transfer_on_shutdown(&self) -> std::result::Result<Option<String>, &'static str> {
        transport::handoff::transfer(&self.node, &self.map).await
    }

    pub async fn submit(&self, command: Command) -> IngressReply {
        let Ok(_permit) = transport::handoff::admit(&self.node, &self.map).await else {
            return IngressReply::Unresolved;
        };
        self.submit_admitted(command).await
    }

    async fn submit_admitted(&self, command: Command) -> IngressReply {
        if let Command::Publish { subject, .. } = &command {
            if !self.machine.catalog_matches(subject).await {
                match transport::catalog_lookup(&self.node, &self.map, subject.clone()).await {
                    Some(true) => {}
                    Some(false) => return IngressReply::CoreOnly,
                    None => return IngressReply::Unresolved,
                }
            }
        }
        IngressReply::Handled(transport::ingress(&self.node, &self.map, command).await)
    }
}

pub struct Prepared {
    node: Server,
    map: PeerMap,
    machine: Machine,
    fresh: bool,
}
impl Prepared {
    pub fn client(&self) -> Client {
        Client {
            node: self.node.clone(),
            map: self.map.clone(),
            machine: self.machine.clone(),
        }
    }

    pub async fn start(
        self,
        channel: ControlChannel,
        stop: oneshot::Receiver<()>,
    ) -> Result<JoinHandle<Result<()>>> {
        let Self {
            node, map, fresh, machine: _machine,
        } = self;
        let bus = map.routed.clone().ok_or("missing broker route bus")?;
        let mut router = bus.attach(channel, map.clone(), node.clone())?;
        node.run();
        if fresh && map.local == 1 {
            if let Err(error) = node.initialize((*map.members).clone()).await {
                router.abort();
                let _ = router.await;
                node.try_shutdown().await?;
                return Err(error.into());
            }
        }
        Ok(tokio::spawn(async move {
            // Missing quorum is not fatal: keep serving Core and reject
            // uncommitted work. The Raft core itself stopping IS fatal.
            let watch = node.wait(None);
            #[cfg(all(target_os = "linux", feature = "local-enrollment"))]
            let pressure = compaction::Binding::monitor(&node, &_machine);
            #[cfg(not(all(target_os = "linux", feature = "local-enrollment")))]
            let pressure = std::future::pending::<Result<()>>();
            let outcome = tokio::select! {
                biased;
                _ = stop => Ok(()),
                result = pressure => result,
                _ = &mut router => {
                    node.try_shutdown().await?;
                    return Err("replica route service terminated".into());
                }
                _ = watch.metrics(|m| m.running_state.is_err() || m.state == openraft::ServerState::Shutdown,
                                  "Raft core stopped") => Err("replica consensus service terminated".into()),
            };
            router.abort();
            let _ = router.await;
            node.try_shutdown().await?;
            outcome
        }))
    }
}
