// SPDX-License-Identifier: Apache-2.0
//! Separate, opt-in local R3 host. The explicit --routed profile attaches
//! to the ordinary broker's Core route sockets; the older profile keeps its
//! private RPC listener. Neither is the standard nats-server entry point.
mod durable;
mod transport;
use nats_conf::{Map, Value as V};
use nats_openraft_apply::{Kind, Machine};
use nkeys::{KeyPair, KeyPairType};
use openraft::{BasicNode, Config, Raft};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Write,
    net::SocketAddr,
    path::Path,
    sync::Arc,
};
use tokio::net::TcpListener;
use transport::{PeerMap, Scope};

type Server = Raft<Kind, Machine>;
type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Group {
    cluster: String,
    stream: String,
    members: [Member; 3],
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    name: String,
    listen: SocketAddr,
    key: String,
}

fn only(map: &Map, fields: &[&str]) -> Result<()> {
    if map.len() != fields.len() || !fields.iter().all(|k| map.contains_key(*k)) {
        return Err(format!("local R3 requires exactly: {}", fields.join(", ")).into());
    }
    Ok(())
}
fn string<'a>(map: &'a Map, k: &str) -> Result<&'a str> {
    match map.get(k) {
        Some(V::String(v)) if !v.is_empty() => Ok(v),
        _ => Err(format!("invalid string field: {k}").into()),
    }
}
fn block<'a>(map: &'a Map, k: &str) -> Result<&'a Map> {
    match map.get(k) {
        Some(V::Map(v)) => Ok(v),
        _ => Err(format!("invalid map field: {k}").into()),
    }
}
fn local(addr: SocketAddr) -> Result<SocketAddr> {
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err("expected fixed loopback endpoint".into());
    }
    Ok(addr)
}
fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
struct Launch {
    addr: SocketAddr,
    token: String,
    name: String,
    rpc: SocketAddr,
    peers: PeerMap,
    store_dir: Option<std::path::PathBuf>,
    routed: Option<(nats_server_rust::RoutedReplicaOptions, nats_rust_routes::ControlPins)>,
}
impl Launch {
    fn load(config: &str, group: &str, seed: &str, full: bool, routed: bool) -> Result<Self> {
        let raw = nats_conf::parse_file(config).map_err(|_| "invalid NATS configuration")?;
        only(
            &raw,
            &[
                "listen",
                "server_name",
                "authorization",
                "jetstream",
                "cluster",
            ],
        )?;
        let addr = local(string(&raw, "listen")?.parse()?)?;
        let name = string(&raw, "server_name")?.to_owned();
        let auth = block(&raw, "authorization")?;
        only(auth, &["token"])?;
        let token = string(auth, "token")?.to_owned();
        if token.len() < 24 || token.bytes().any(|b| !b.is_ascii_graphic()) {
            return Err("use a separate, randomly generated local client token".into());
        }
        let cluster = block(&raw, "cluster")?;
        let routed_opts = if routed {
            only(cluster, &["name", "listen", "routes", "pool_size", "no_advertise", "compression"])?;
            Some(nats_server_rust::RoutedReplicaOptions::from_map(&raw)?)
        } else {
            only(cluster, &["name", "listen", "routes"])?;
            None
        };
        let rpc = local(string(cluster, "listen")?.parse()?)?;
        let store_dir = if full {
            let js = block(&raw, "jetstream")?;
            only(js, &["store_dir"])?;
            let d = std::path::PathBuf::from(string(js, "store_dir")?);
            if !d.is_absolute() || !fs::symlink_metadata(&d)?.is_dir() {
                return Err("use a dedicated existing absolute store directory".into());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if fs::metadata(&d)?.permissions().mode() & 0o077 != 0 {
                    return Err("use an owner-only store directory".into());
                }
            }
            Some(d)
        } else {
            if raw.get("jetstream") != Some(&V::Bool(true)) {
                return Err("local R3 requires jetstream: true; no persistent options supported".into());
            }
            None
        };
        let mut pins: Group = serde_json::from_slice(&fs::read(group)?)?;
        if !identifier(&pins.cluster)
            || !identifier(&pins.stream)
            || pins.cluster != string(cluster, "name")?
        {
            return Err("invalid or mismatched stream/cluster namespace".into());
        }
        pins.members.sort_by(|a, b| a.name.cmp(&b.name));
        let mut names = BTreeMap::new();
        let mut trusted = BTreeMap::new();
        let mut members = BTreeMap::new();
        let mut endpoints = BTreeSet::new();
        let mut keys = BTreeSet::new();
        let mut id = None;
        for (index, member) in pins.members.iter().enumerate() {
            let i = index as u64 + 1;
            let key = KeyPair::from_public_key(&member.key).map_err(|_| "invalid server pin")?;
            if !identifier(&member.name)
                || names.values().any(|n| n == &member.name)
                || key.key_pair_type() != KeyPairType::Server
                || !keys.insert(key.public_key())
                || !endpoints.insert(local(member.listen)?)
                || member.listen == addr
            {
                return Err("voter names, keys and addresses must be distinct".into());
            }
            if name == member.name && rpc == member.listen {
                id = Some(i);
            }
            names.insert(i, member.name.clone());
            trusted.insert(i, key);
            members.insert(i, BasicNode::new(member.listen.to_string()));
        }
        let id = id.ok_or("local server identity not pinned")?;
        endpoints.remove(&rpc);
        let Some(V::Array(routes)) = cluster.get("routes") else {
            return Err("expected routes".into());
        };
        let mut declared = BTreeSet::new();
        for route in routes {
            let V::String(route) = route else {
                return Err("invalid route".into());
            };
            declared.insert(local(
                route
                    .strip_prefix("nats://")
                    .or_else(|| route.strip_prefix("nats-route://").filter(|_| routed))
                    .ok_or("invalid route scheme")?
                    .parse()?,
            )?);
        }
        if routes.len() != 2 || declared != endpoints {
            return Err("routes must match both other pinned endpoints".into());
        }
        private_file(seed)?;
        let own = Arc::new(
            KeyPair::from_seed(fs::read_to_string(seed)?.trim())
                .map_err(|_| "invalid local server key")?,
        );
        if own.public_key() != trusted[&id].public_key() {
            return Err("server key does not match local pin".into());
        }
        let prefix = if routed { "full-v1:routed-v1:" } else if full { "full-v1:" } else { "" };
        let group = format!("{prefix}{}", serde_json::to_string(&pins)?);
        let route_setup = routed_opts.map(|opts| {
            let control = nats_rust_routes::ControlPins {
                own: own.clone(),
                group: group.clone(),
                members: pins.members.map(|p| nats_rust_routes::ControlMember {
                    server_id: p.key, name: p.name, listen: p.listen,
                }),
            };
            (opts, control)
        });
        let peers = PeerMap {
            routed: routed.then(|| Arc::new(transport::route_rpc::Bus::default())),
            local: id,
            forward: true,
            group,
            scope: Some(Arc::new(Scope {
                cluster: pins.cluster,
                stream: Some(pins.stream),
                names,
            })),
            own,
            trusted: Arc::new(trusted),
            members: Arc::new(members),
        };
        Ok(Self {
            addr,
            token,
            name,
            rpc,
            peers,
            store_dir,
            routed: route_setup,
        })
    }
}
fn private_file(path: &str) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.file_type().is_file() {
        return Err("expected regular private file".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err("expected owner-only file permissions".into());
        }
    }
    Ok(())
}
fn new_key(path: &str) -> Result<()> {
    #[cfg(not(unix))]
    {
        let _ = path;
        return Err("local key provisioning requires Unix".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let pair = KeyPair::new_server();
        let mut out = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(path)?;
        writeln!(out, "{}", pair.seed()?)?;
        out.sync_all()?;
        println!("{}", pair.public_key());
        Ok(())
    }
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1).collect::<Vec<_>>();
    let routed = args.len() == 8 && args.last().is_some_and(|v| v == "--routed");
    if routed { args.pop(); }
    let (mode, config, pins, seed) = match args.as_slice() {
        [flag, path] if flag == "--new-local-key" => return new_key(path),
        [flag, c, conf, p, pins, k, seed]
            if matches!(flag.as_str(), "--ephemeral-r3" | "--provision-r3" | "--resume-r3")
                && c == "-c" && p == "--pins" && k == "--server-key" =>
            (flag.as_str(), conf, pins, seed),
        _ => return Err("usage: nats-r3-local (--ephemeral-r3|--provision-r3|--resume-r3) -c local.conf --pins pins.json --server-key local.seed [--routed] | --new-local-key local.seed".into()),
    };
    let full = mode != "--ephemeral-r3";
    let fresh = mode != "--resume-r3";
    if routed && !full { return Err("routed replicas require persisted voter state".into()); }
    if full && !cfg!(unix) { return Err("bounded full-log host currently requires Unix".into()); }
    private_file(config)?;
    let Launch { addr, token, name, rpc, peers, store_dir, routed: setup } = Launch::load(config, pins, seed, full, routed)?;
    let seed_path = Path::new(seed).canonicalize()?;
    let mut used = seed_path.as_os_str().to_os_string();
    used.push(".used");
    let mut cfg = Config { heartbeat_interval: 150, election_timeout_min: 850, election_timeout_max: 1450, enable_pre_vote: Some(true), ..Config::default() };
    let node = if let Some(store_dir) = store_dir {
        use openraft::storage::{RaftLogStorage, RaftStateMachine};
        let identity = serde_json::to_vec(&(peers.local, &peers.group, store_dir.canonicalize()?))?;
        if fresh {
            let mut f = fs::OpenOptions::new().create_new(true).write(true).open(&used).map_err(|_| "only a fresh voter identity may be provisioned")?;
            f.write_all(&identity)?;
            f.sync_all()?;
            fs::File::open(seed_path.parent().ok_or("seed has no parent")?)?.sync_all()?;
        } else if !fs::symlink_metadata(&used)?.is_file() || fs::read(&used)? != identity {
            return Err("expected the original provisioned voter and store".into());
        }
        let mut log = durable::Store::open(&store_dir, peers.local, &peers.group, fresh)?;
        let committed = log.read_committed().await?;
        let mut machine = Machine::default();
        cfg.snapshot_policy = openraft::SnapshotPolicy::Never;
        let node = Server::build(peers.local, Arc::new(cfg.validate()?), peers.clone(), log, machine.clone()).await?;
        if !fresh {
            let (applied, members) = machine.applied_state().await?;
            if applied.is_none() || applied != committed || !members.voter_ids().eq(peers.members.keys().copied()) {
                return Err("local replay does not cover committed group".into());
            }
            let mut record = machine.startup_evidence(peers.scope.as_ref().and_then(|s| s.stream.as_deref()).ok_or("missing stream scope")?).await?;
            record["committed"] = serde_json::to_value(committed)?;
            println!("{record}");
            std::io::stdout().flush()?;
        }
        let link = if routed { "pinned NATS Core routes, Rust-only signed control" } else { "private signed RPC instead of NATS routes" };
        eprintln!("EXPERIMENTAL: bounded whole-log R3, max 4096 log entries and 16 MiB; no snapshots, {link}");
        node
    } else {
        fs::File::create_new(&used).map_err(|_| "requires a fresh, one-shot local identity")?;
        eprintln!("EXPERIMENTAL: ephemeral Raft, no disk durability; private signed RPC instead of NATS routes");
        Server::build(peers.local, Arc::new(cfg.validate()?), peers.clone(), log_mem::LogStore::<Kind>::default(), Machine::default()).await?
    };
    if let Some((opts, pins)) = setup {
        let raft = node.clone();
        let attached = peers.clone();
        let (server, channel) = nats_server_rust::Server::start_routed_replica(opts, pins, move |op| {
            let n = raft.clone();
            let map = attached.clone();
            async move { transport::ingress(&n, &map, op).await }
        }).await?;
        let bus = peers.routed.clone().ok_or("missing route backend")?;
        let mut router = bus.attach(channel, peers.clone(), node.clone())?;
        node.run();
        if fresh && peers.local == 1 {
            node.initialize((*peers.members).clone()).await?;
        }
        eprintln!("local R3 {name} client={} route={rpc}", server.local_addr());
        let failed = tokio::select! { _=&mut router=>true, r=tokio::signal::ctrl_c()=>{r?;false} };
        server.shutdown().await?;
        node.shutdown().await?;
        router.abort();
        if failed {
            return Err("replica route handler stopped".into());
        }
        return Ok(());
    }
    let listener = TcpListener::bind(rpc).await?;
    node.run();
    let mut rpc_loop = tokio::spawn(transport::listen(listener, peers.clone(), node.clone()));
    if fresh && peers.local == 1 {
        node.initialize((*peers.members).clone()).await?;
    }
    let raft = node.clone();
    let server = nats_server_rust::Server::start_replica_ingress_at(
        addr,
        Some(name.clone()),
        token,
        move |operation| {
            let n = raft.clone();
            let map = peers.clone();
            async move { transport::ingress(&n, &map, operation).await }
        },
    )
    .await?;
    eprintln!("local R3 {name} client={} rpc={rpc}", server.local_addr());
    let failed = tokio::select! { _=&mut rpc_loop=>true, r=tokio::signal::ctrl_c()=>{r?;false} };
    server.shutdown().await?;
    node.shutdown().await?;
    rpc_loop.abort();
    if failed {
        return Err("local RPC listener stopped".into());
    }
    Ok(())
}
