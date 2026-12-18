// SPDX-License-Identifier: Apache-2.0
//! Test-only: a distinct OS process for each Raft voter. The driver uses
//! inherited stdio; private RPCs use signed loopback TCP.
#[path = "../src/r3/transport.rs"]
mod transport;
use nats_openraft_apply::{disk, Kind, Machine, Meta, Request};
use nats_rust_jetstream::replica::Command;
use nkeys::KeyPair;
use openraft::storage::RaftStateMachine;
use openraft::type_config::TypeConfigExt;
use openraft::{BasicNode, Config, Raft, RaftSnapshotBuilder};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::{self, BufRead, BufReader, Write},
    process::{Child, Stdio},
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::mpsc as pipe, time::timeout};
use transport::PeerMap;

type Server = Raft<Kind, Machine>;
const LIMIT: Duration = Duration::from_secs(10);
const MARK: &str = "R3-PIPE:";
fn emit(v: Value) {
    println!("{MARK}{v}");
    io::stdout().flush().unwrap();
}

// Only invoked by the process driver through inherited pipes.
#[test]
#[ignore = "private child process entry; run the signed_tcp scenarios"]
fn voter_process() {
    let Ok(raw) = std::env::var("NATS_R3_TEST_VOTER") else {
        return;
    };
    let id: u64 = raw.parse().unwrap();
    assert!((1..=3).contains(&id));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(voter(id));
}
async fn voter(id: u64) {
    // Enter before the first bind, key generation, Raft creation or peer call.
    // No application bytes arrive over the control pipe: only identity + meta.
    if let Some(path) = std::env::var_os("NATS_R3_OFFLINE_RESTORE") {
        let mut line = String::new();
        io::stdin().read_line(&mut line).unwrap();
        let meta: Meta = serde_json::from_str(&line).unwrap();
        let root = std::path::Path::new(&path);
        assert!(disk::load(root, if id == 1 { 2 } else { 1 }, &meta)
            .await
            .is_err());
        let mut other = meta.clone();
        other.last_log_id = meta.last_membership.log_id().clone();
        assert!(disk::load(root, id, &other).await.is_err());
        other.last_log_id = meta.last_log_id.clone();
        other.last_membership = nats_openraft_apply::Membership::new(
            meta.last_log_id.clone(),
            meta.last_membership.membership().clone(),
        );
        assert!(disk::load(root, id, &other).await.is_err());
        let mut machine = disk::load(root, id, &meta).await.unwrap();
        assert_eq!(
            machine.applied_state().await.unwrap(),
            (meta.last_log_id.clone(), meta.last_membership.clone())
        );
        let snap = machine.get_current_snapshot().await.unwrap().unwrap();
        // Verify observable values and deduplication on a detached copy,
        // never by serving reads from a node without a quorum.
        #[derive(serde::Deserialize)]
        struct Image {
            state: Vec<u8>,
        }
        let bytes = serde_json::from_slice::<Image>(&snap.snapshot).unwrap();
        let mut app = nats_rust_jetstream::replica::Replica::restore(&bytes.state).unwrap();
        let info = Command::Info { name: "R".into() };
        let state = app.apply(0, &info).unwrap()["state"].clone();
        let last = state["last_seq"].as_u64().unwrap();
        assert!((1..=2).contains(&last));
        assert_eq!(state["messages"], last);
        for seq in 1..=last {
            let (encoded, payload) = if seq == 1 {
                ("YmVmb3JlAP8=", b"before\0\xff".as_slice())
            } else {
                ("YWZ0ZXI=", b"after".as_slice())
            };
            let readback = app.apply(0, &read(seq)).unwrap();
            assert_eq!(readback["message"]["seq"], seq);
            assert_eq!(readback["message"]["data"], encoded);
            let dup = app
                .apply(
                    0,
                    &Command::Publish {
                        subject: "events.data".into(),
                        headers: format!("NATS/1.0\r\nNats-Msg-Id: m{seq}\r\n\r\n").into_bytes(),
                        payload: payload.to_vec(),
                    },
                )
                .unwrap();
            assert_eq!(dup["seq"], seq);
            assert_eq!(dup["duplicate"], true);
        }
        assert_eq!(app.apply(0, &info).unwrap()["state"], state);
        emit(json!({
            "pid":std::process::id(), "last":last,
            "image":{"meta":snap.meta,"data":snap.snapshot}
        }));
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let own = Arc::new(KeyPair::new_server());
    emit(
        json!({"pid":std::process::id(),"address":listener.local_addr().unwrap(),"key":own.public_key()}),
    );
    // Register the endpoint, but do not let any RPCs queue for the late
    // voter: until its start command the socket only accepts and closes.
    let (tx, mut input) = pipe::channel(1);
    thread::spawn(move || {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            if tx.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let init = loop {
        tokio::select! {
            line=input.recv()=>break line.expect("bootstrap from parent"),
            socket=listener.accept()=>{drop(socket.unwrap());}
        }
    };
    let (pins, compact, forward): (BTreeMap<u64, Value>, bool, bool) =
        serde_json::from_str(&init).unwrap();
    assert_eq!(pins.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3]);
    let mut members = BTreeMap::new();
    let mut keys = BTreeMap::new();
    for (&i, pin) in &pins {
        members.insert(i, BasicNode::new(pin["address"].as_str().unwrap()));
        keys.insert(
            i,
            KeyPair::from_public_key(pin["key"].as_str().unwrap()).unwrap(),
        );
    }
    assert_eq!(keys[&id].public_key(), own.public_key());
    let peers = PeerMap {
        #[cfg(feature = "r3-cli")]
        routed: None,
        local: id,
        forward,
        scope: None,
        group: serde_json::to_string(&pins).unwrap(),
        own,
        trusted: Arc::new(keys),
        members: Arc::new(members.clone()),
    };
    let mut cfg = Config {
        heartbeat_interval: 150,
        election_timeout_min: 850,
        election_timeout_max: 1450,
        enable_pre_vote: Some(true),
        ..Config::default()
    };
    if compact {
        cfg.purge_batch_size = 1;
        cfg.max_in_snapshot_log_to_keep = 0;
    }
    let mut machine = Machine::default();
    let node = Server::new(
        id,
        Arc::new(cfg.validate().unwrap()),
        peers.clone(),
        log_mem::LogStore::<Kind>::default(),
        machine.clone(),
    )
    .await
    .unwrap();
    let listener = tokio::spawn(transport::listen(listener, peers.clone(), node.clone()));
    let mut broker = None;
    emit(json!("ready"));
    while let Some(cmd) = input.recv().await {
        let v: Value = serde_json::from_str(&cmd).unwrap();
        match v.as_str() {
            Some("broker") => {
                assert!(broker.is_none());
                let token = format!("{:032x}", rand::random::<u128>());
                let handle = node.clone();
                let map = peers.clone();
                let server = nats_server_rust::Server::start_replica_ingress(
                    token.clone(),
                    move |operation| {
                        let node = handle.clone();
                        let peers = map.clone();
                        async move { transport::ingress(&node, &peers, operation).await }
                    },
                )
                .await
                .unwrap();
                emit(json!({"port":server.local_addr().port(),"token":token}));
                broker = Some(server);
            }
            Some("init") => {
                node.initialize(members.clone()).await.unwrap();
                emit(json!("initialized"));
            }
            Some("leader") => emit(json!(node.current_leader().await)),
            Some("quorum") => {
                let m = node
                    .wait(Some(LIMIT))
                    .leader_with_quorum_acked(Some(Kind::now()), "fresh majority")
                    .await
                    .unwrap();
                assert_eq!(m.current_leader, Some(id));
                assert_eq!(
                    m.membership_config.voter_ids().collect::<Vec<_>>(),
                    vec![1, 2, 3]
                );
                emit(json!("ready"));
            }
            Some("purge") => {
                let pos = machine.applied_state().await.unwrap().0.unwrap();
                node.trigger().snapshot().await.unwrap();
                node.wait(Some(LIMIT))
                    .snapshot(pos.clone(), "prefix snapshot")
                    .await
                    .unwrap();
                node.wait(Some(LIMIT))
                    .purged(Some(pos.clone()), "purged prefix")
                    .await
                    .unwrap();
                emit(json!(pos.index()));
            }
            Some("installed") => {
                let snap = machine
                    .get_current_snapshot()
                    .await
                    .unwrap()
                    .expect("received a snapshot");
                emit(json!({"meta":snap.meta,"data":snap.snapshot}));
            }
            Some("no-campaign") => {
                node.runtime_config().elect(false);
                emit(json!("voting-only"));
            }
            Some("image") => {
                let snap = machine
                    .get_snapshot_builder()
                    .await
                    .build_snapshot()
                    .await
                    .unwrap();
                emit(json!({"meta":snap.meta,"data":snap.snapshot}));
            }
            Some("through") => emit(json!(machine
                .applied_state()
                .await
                .unwrap()
                .0
                .map(|l| l.index()))),
            Some("stop") => break,
            None if v.get("checkpoint_dir").is_some() => {
                let dir = std::path::Path::new(v["checkpoint_dir"].as_str().unwrap());
                let meta = disk::save(&mut machine, dir, id).await.unwrap();
                let err = disk::save(&mut machine, dir, id).await.unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
                emit(json!(meta));
            }
            None => {
                let request: Request = serde_json::from_value(v).unwrap();
                let r = timeout(LIMIT, node.client_write(request))
                    .await
                    .unwrap()
                    .unwrap();
                emit(
                    json!({"term":r.log_id.committed_leader_id().term,"index":r.log_id.index(),"result":r.data.result.unwrap().unwrap()}),
                );
            }
            _ => panic!("unknown controller operation"),
        }
    }
    if let Some(b) = broker {
        b.shutdown().await.unwrap();
    }
    node.shutdown().await.unwrap();
    listener.abort();
    emit(json!("stopped"));
}

struct Voter {
    child: Child,
    rx: mpsc::Receiver<Value>,
}
impl Drop for Voter {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Voter {
    fn spawn(id: u64) -> Self {
        Self::start(id, None)
    }
    fn start(id: u64, restore: Option<&std::path::Path>) -> Self {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.env_remove("NATS_R3_OFFLINE_RESTORE");
        if let Some(dir) = restore {
            command.env("NATS_R3_OFFLINE_RESTORE", dir);
        }
        command
            .args([
                "--ignored",
                "--exact",
                "voter_process",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("NATS_R3_TEST_VOTER", id.to_string());
        Self::piped(command)
    }
    fn piped(mut command: std::process::Command) -> Self {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if let Some((_, raw)) = line.split_once(MARK) {
                    if tx.send(serde_json::from_str(raw).unwrap()).is_err() {
                        break;
                    }
                }
            }
        });
        Self { child, rx }
    }
    fn receive(&self) -> Value {
        self.rx
            .recv_timeout(LIMIT + Duration::from_secs(2))
            .expect("voter response")
    }
    fn ask(&mut self, v: Value) -> Value {
        writeln!(self.child.stdin.as_mut().unwrap(), "{v}").unwrap();
        self.receive()
    }
    fn command(&mut self, ns: u64, operation: Command) -> Value {
        self.ask(json!(Request {
            proposed_ns: ns,
            operation
        }))
    }
    fn stop(mut self) {
        assert_eq!(self.ask(json!("stop")), "stopped");
        assert!(self.child.wait().unwrap().success());
    }
}
type Cluster = BTreeMap<u64, Voter>;
fn elected(nodes: &mut Cluster) -> u64 {
    let end = Instant::now() + LIMIT;
    loop {
        let states = nodes
            .values_mut()
            .map(|p| p.ask(json!("leader")).as_u64())
            .collect::<Vec<_>>();
        if let Some(id) = states[0] {
            if nodes.contains_key(&id) && states.iter().all(|n| *n == Some(id)) {
                assert_eq!(nodes.get_mut(&id).unwrap().ask(json!("quorum")), "ready");
                return id;
            }
        }
        assert!(Instant::now() < end, "leader convergence: {states:?}");
        thread::sleep(Duration::from_millis(25));
    }
}
fn wait_applied(nodes: &mut Cluster, index: u64) {
    let end = Instant::now() + LIMIT;
    loop {
        if nodes.values_mut().all(|p| p.ask(json!("through")) == index) {
            break;
        }
        assert!(Instant::now() < end, "no agreement on applied {index}");
        thread::sleep(Duration::from_millis(25));
    }
}
fn aligned(nodes: &mut Cluster, index: u64) -> Value {
    wait_applied(nodes, index);
    let images = nodes
        .values_mut()
        .map(|p| p.ask(json!("image")))
        .collect::<Vec<_>>();
    assert!(images.windows(2).all(|p| p[0] == p[1]));
    images.into_iter().next().unwrap()
}
fn publish(seq: u8) -> Command {
    Command::Publish {
        subject: "events.test".into(),
        headers: format!("NATS/1.0\r\nNats-Msg-Id: event-{seq}\r\n\r\n").into_bytes(),
        payload: vec![seq, 0, 255],
    }
}
fn read(sequence: u64) -> Command {
    Command::Get {
        name: "R".into(),
        sequence,
    }
}

#[test]
fn signed_tcp_process_failover() {
    exercise(false);
}

#[test]
fn signed_tcp_snapshot_recipient_leads() {
    exercise(true);
}

fn exercise(late: bool) {
    let mut nodes = Cluster::new();
    let mut pins = BTreeMap::new();
    for id in 1..=3 {
        let proc = Voter::spawn(id);
        let info = proc.receive();
        assert_eq!(info["pid"], proc.child.id());
        pins.insert(id, info);
        nodes.insert(id, proc);
    }
    let pids: std::collections::BTreeSet<_> = nodes.values().map(|p| p.child.id()).collect();
    assert_eq!(pids.len(), 3);
    assert!(!pids.contains(&std::process::id()));
    let pending = if late { nodes.remove(&3) } else { None };
    for node in nodes.values_mut() {
        assert_eq!(node.ask(json!([pins, late, false])), "ready");
    }
    assert_eq!(nodes.get_mut(&1).unwrap().ask(json!("init")), "initialized");
    let first = elected(&mut nodes);
    let writer = nodes.get_mut(&first).unwrap();
    let r = writer.command(
        10,
        Command::Create {
            name: "R".into(),
            config: json!({"name":"R","subjects":["events.*"],"storage":"file","num_replicas":3}),
        },
    );
    assert_eq!(r["result"]["config"]["num_replicas"], 3);
    let before = writer.command(20, publish(1));
    assert_eq!(before["result"]["seq"], 1);
    let prefix = before["index"].as_u64().unwrap();
    let old = aligned(&mut nodes, prefix);
    if let Some(mut third) = pending {
        let writer = nodes.get_mut(&first).unwrap();
        assert_eq!(writer.ask(json!("purge")), prefix);
        let suffix = writer.command(25, publish(2));
        assert_eq!(suffix["result"]["seq"], 2);
        let index = suffix["index"].as_u64().unwrap();
        assert!(index > prefix);
        assert_eq!(third.ask(json!([pins, late, false])), "ready");
        nodes.insert(3, third);
        wait_applied(&mut nodes, index);
        // Must be the actual transferred prefix, before we trigger any
        // local snapshot on the recipient. Matching log index is not enough.
        assert_eq!(nodes.get_mut(&3).unwrap().ask(json!("installed")), old);
        let new = aligned(&mut nodes, index);
        assert_ne!(new["data"], old["data"]);
        let other = if first == 1 { 2 } else { 1 };
        assert_eq!(
            nodes.get_mut(&other).unwrap().ask(json!("no-campaign")),
            "voting-only"
        );
        eprintln!("TCP voter 3 installed exact purged prefix {prefix}, applied suffix {index}");
    }
    nodes.remove(&first).unwrap().stop();
    let second = elected(&mut nodes);
    assert_ne!(first, second);
    if late {
        assert_eq!(second, 3);
    }
    let writer = nodes.get_mut(&second).unwrap();
    let after = writer.command(30, read(1));
    assert!(after["term"].as_u64().unwrap() > before["term"].as_u64().unwrap());
    assert_eq!(after["result"]["message"]["data"], "AQD/");
    let duplicate = writer.command(40, publish(1));
    assert_eq!(duplicate["result"]["duplicate"], true);
    assert_eq!(duplicate["result"]["seq"], 1);
    let seq = if late {
        let old = writer.command(42, read(2));
        assert_eq!(old["result"]["message"]["data"], "AgD/");
        let ack = writer.command(45, publish(2));
        assert_eq!(ack["result"]["duplicate"], true);
        assert_eq!(ack["result"]["seq"], 2);
        3
    } else {
        2
    };
    assert_eq!(writer.command(50, publish(seq))["result"]["seq"], seq);
    let last = writer.command(60, read(seq as u64));
    assert_eq!(
        last["result"]["message"]["data"],
        if late { "AwD/" } else { "AgD/" }
    );
    aligned(&mut nodes, last["index"].as_u64().unwrap());
    eprintln!("signed TCP voters {pids:?}: leader {first} -> {second}, term {} -> {}, old payload / dedup / seq={seq}, 3 then 2 matching images",before["term"],last["term"]);
    for (_, node) in nodes {
        node.stop();
    }
}

#[test]
#[ignore = "requires NATS_R3_PYTHON with released nats-py 2.17.0"]
fn official_client_ingress_failover() {
    client_scenario(false);
}

#[test]
#[ignore = "requires NATS_R3_PYTHON with released nats-py 2.17.0"]
fn official_client_offline_checkpoint_recovery() {
    client_scenario(true);
}

fn client_cluster(forward: bool) -> (Cluster, BTreeMap<u64, Value>) {
    let mut nodes = Cluster::new();
    let mut pins = BTreeMap::new();
    for id in 1..=3 {
        let proc = Voter::spawn(id);
        let info = proc.receive();
        assert_eq!(info["pid"], proc.child.id());
        pins.insert(id, info);
        nodes.insert(id, proc);
    }
    let mut endpoints = BTreeMap::new();
    for (&id, node) in nodes.iter_mut() {
        assert_eq!(node.ask(json!([pins, false, forward])), "ready");
        endpoints.insert(id, node.ask(json!("broker")));
    }
    assert_eq!(nodes.get_mut(&1).unwrap().ask(json!("init")), "initialized");
    (nodes, endpoints)
}

fn client_scenario(checkpoint: bool) {
    let mut images = Vec::new();
    let python = std::env::var("NATS_R3_PYTHON").expect("path to nats-py 2.17.0 python");
    let (mut nodes, endpoints) = client_cluster(false);
    let run = |nodes: &mut Cluster, id: u64, phase: &str| {
        let endpoint = &endpoints[&id];
        let ready = nodes
            .get_mut(&id)
            .unwrap()
            .ask(json!("through"))
            .as_u64()
            .unwrap();
        let status = std::process::Command::new(&python)
            .args(["-B", "-O", "tests/ingress.py"])
            .arg(endpoint["port"].to_string())
            .arg(phase)
            .env("NATS_TEST_TOKEN", endpoint["token"].as_str().unwrap())
            .status()
            .unwrap();
        assert!(status.success());
        let through = nodes
            .get_mut(&id)
            .unwrap()
            .ask(json!("through"))
            .as_u64()
            .unwrap();
        assert!(through >= ready + if phase == "before" { 4 } else { 5 });
        aligned(nodes, through)
    };
    let mut save = |nodes: &mut Cluster, image: Value, last: u64| {
        for (&id, node) in nodes.iter_mut() {
            let dir = tempfile::tempdir().unwrap();
            let meta = node.ask(json!({"checkpoint_dir":dir.path()}));
            assert_eq!(meta, image["meta"]);
            images.push((id, node.child.id(), dir, image.clone(), last));
        }
    };
    let first = elected(&mut nodes);
    let before = run(&mut nodes, first, "before");
    if checkpoint {
        save(&mut nodes, before, 1);
    }
    nodes.remove(&first).unwrap().stop();
    let second = elected(&mut nodes);
    assert_ne!(first, second);
    let after = run(&mut nodes, second, "after");
    if checkpoint {
        save(&mut nodes, after, 2);
    }
    eprintln!("official client, three signed voters: leader {first} -> {second}; 3 then 2 matching images");
    for (_, node) in nodes {
        node.stop();
    }

    // Every serving voter is now gone; no peer can bootstrap the image.
    if checkpoint {
        assert_eq!(images.len(), 5);
        for (id, pid, dir, image, last) in images {
            let mut fresh = Voter::start(id, Some(dir.path()));
            let got = fresh.ask(image["meta"].clone());
            assert_eq!(got["pid"], fresh.child.id());
            assert_ne!(pid, fresh.child.id());
            assert!(fresh.child.wait().unwrap().success());
            assert_eq!(got["image"], image);
            assert_eq!(got["last"], last);
            let meta: Meta = serde_json::from_value(image["meta"].clone()).unwrap();
            assert_eq!(
                meta.last_membership.voter_ids().collect::<Vec<_>>(),
                [1, 2, 3]
            );
            eprintln!(
                "offline voter {id}: PID {pid} -> {}, original directory, exact image + read/dedup 1..={last}, applied={}, membership={:?} [1,2,3]",
                fresh.child.id(), image["meta"]["last_log_id"], meta.last_membership.log_id()
            );
        }
    }
}

#[test]
#[ignore = "requires NATS_R3_PYTHON with released nats-py 2.17.0"]
fn official_client_fixed_follower_failover() {
    let python = std::env::var("NATS_R3_PYTHON").expect("path to nats-py 2.17.0 python");
    let (mut nodes, endpoints) = client_cluster(true);
    let first = elected(&mut nodes);
    let follower = *nodes.keys().find(|&&id| id != first).unwrap();
    let ingress = nodes[&follower].child.id();
    let endpoint = &endpoints[&follower];
    assert_eq!(
        nodes.get_mut(&follower).unwrap().ask(json!("no-campaign")),
        "voting-only"
    );
    let mut command = std::process::Command::new(python);
    command
        .args(["-B", "-u", "-O", "tests/ingress.py"])
        .arg(endpoint["port"].to_string())
        .arg("fixed")
        .env("NATS_TEST_TOKEN", endpoint["token"].as_str().unwrap());
    let ready = nodes
        .get_mut(&first)
        .unwrap()
        .ask(json!("through"))
        .as_u64()
        .unwrap();
    let mut client = Voter::piped(command);
    let client_pid = client.child.id();
    assert_eq!(client.receive(), json!({"phase":"before","reconnects":0}));
    let through = nodes
        .get_mut(&first)
        .unwrap()
        .ask(json!("through"))
        .as_u64()
        .unwrap();
    assert_eq!(through, ready + 4);
    let before = aligned(&mut nodes, through);

    // An actual abrupt leader process exit, not an in-process role swap.
    let mut dead = nodes.remove(&first).unwrap();
    dead.child.kill().unwrap();
    assert!(!dead.child.wait().unwrap().success());
    let second = elected(&mut nodes);
    assert_ne!(first, second);
    assert_ne!(follower, second);
    assert_eq!(nodes[&follower].child.id(), ingress);
    let ready = nodes
        .get_mut(&second)
        .unwrap()
        .ask(json!("through"))
        .as_u64()
        .unwrap();
    assert_eq!(
        client.ask(json!("after")),
        json!({"phase":"after","reconnects":0})
    );
    let through = nodes
        .get_mut(&second)
        .unwrap()
        .ask(json!("through"))
        .as_u64()
        .unwrap();
    assert_eq!(through, ready + 5);
    let after = aligned(&mut nodes, through);
    assert_ne!(
        before["meta"]["last_log_id"]["leader_id"],
        after["meta"]["last_log_id"]["leader_id"]
    );

    let mut dead = nodes.remove(&second).unwrap();
    dead.child.kill().unwrap();
    assert!(!dead.child.wait().unwrap().success());
    assert_eq!(
        client.ask(json!("lost-majority")),
        json!({"phase":"lost-majority","reconnects":0})
    );
    assert!(client.child.wait().unwrap().success());
    assert_eq!(nodes[&follower].child.id(), ingress);
    eprintln!(
        "official nats-py fixed client PID {client_pid}, TCP ingress voter {follower} PID {ingress}: leader {first} -> {second} after kill; seq 1 -> 2, applied {before_id} -> {after_id}, no reconnect/redial, 503 without majority",
        before_id = before["meta"]["last_log_id"], after_id = after["meta"]["last_log_id"],
    );
    nodes.remove(&follower).unwrap().stop();
}
