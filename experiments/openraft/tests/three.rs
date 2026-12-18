// SPDX-License-Identifier: Apache-2.0
//! Three real OpenRaft instances, no network listener and no production data.
//! This deliberately uses the library's volatile test log. Not a crash test.
use nats_openraft_apply::{Kind, Machine, Request, Snapshot};
use nats_rust_jetstream::replica::Command;
use openraft::alias::VoteOf;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::storage::RaftStateMachine;
use openraft::type_config::TypeConfigExt;
use openraft::{BasicNode, Config, OptionalSend, Raft, RaftSnapshotBuilder};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{sleep, timeout};

type Node = Raft<Kind, Machine>;
#[derive(Clone, Default)]
struct Bus(Arc<Mutex<BTreeMap<u64, Node>>>);
struct Peer(Bus, u64);
fn unreachable(e: impl ToString) -> RPCError<Kind> {
    RPCError::Unreachable(Unreachable::from_string(e.to_string()))
}
impl Peer {
    fn server(&self) -> Result<Node, RPCError<Kind>> {
        self.0
             .0
            .lock()
            .unwrap()
            .get(&self.1)
            .cloned()
            .ok_or_else(|| unreachable("stopped test node"))
    }
}

impl RaftNetworkFactory<Kind> for Bus {
    type Network = Peer;
    async fn new_client(&mut self, id: u64, _: &BasicNode) -> Peer {
        Peer(self.clone(), id)
    }
}
impl RaftNetworkV2<Kind> for Peer {
    type SnapshotData = Vec<u8>;
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<Kind>,
        _: RPCOption,
    ) -> Result<AppendResult<Kind>, RPCError<Kind>> {
        self.server()?
            .append_entries(req)
            .await
            .map_err(unreachable)
    }
    async fn vote(
        &mut self,
        req: VoteRequest<Kind>,
        _: RPCOption,
    ) -> Result<VoteResponse<Kind>, RPCError<Kind>> {
        self.server()?.vote(req).await.map_err(unreachable)
    }
    async fn pre_vote(
        &mut self,
        req: VoteRequest<Kind>,
        _: RPCOption,
    ) -> Result<VoteResponse<Kind>, RPCError<Kind>> {
        self.server()?.pre_vote(req).await.map_err(unreachable)
    }
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Kind>,
        snap: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<Kind>, StreamingError<Kind>> {
        let node = self.server()?;
        tokio::select! {
            closed=cancel=>Err(StreamingError::Closed(closed)),
            result=node.install_full_snapshot(vote,snap)=>Ok(result.map_err(unreachable)?),
        }
    }
}

impl Bus {
    async fn start(&self, id: u64, config: &Arc<Config>) -> (Node, Machine) {
        let sm = Machine::default();
        let r = Node::new(
            id,
            config.clone(),
            self.clone(),
            log_mem::LogStore::<Kind>::default(),
            sm.clone(),
        )
        .await
        .unwrap();
        assert!(self.0.lock().unwrap().insert(id, r.clone()).is_none());
        (r, sm)
    }

    async fn stop(&self, id: u64) {
        let n = self.0.lock().unwrap().remove(&id).unwrap();
        n.shutdown().await.unwrap();
    }
    async fn elected(&self) -> (u64, Node) {
        timeout(Duration::from_secs(8), async {
            loop {
                let live = self.0.lock().unwrap().clone();
                let mut leaders = Vec::new();
                for node in live.values() {
                    leaders.push(node.current_leader().await);
                }
                if let Some(Some(id)) = leaders.first() {
                    if leaders.iter().all(|l| *l == Some(*id)) && live.contains_key(id) {
                        // Agreement on the ID does not imply the new leader
                        // has a valid lease yet. Require a fresh majority ACK
                        // before issuing any client command, without retrying it.
                        let ready = live[id]
                            .wait(Some(Duration::from_secs(5)))
                            .leader_with_quorum_acked(Some(Kind::now()), "post-election quorum")
                            .await
                            .expect("leader should obtain a fresh lease");
                        assert_eq!(ready.current_leader, Some(*id));
                        assert_eq!(
                            ready.membership_config.voter_ids().collect::<Vec<_>>(),
                            vec![1, 2, 3]
                        );
                        return (*id, live[id].clone());
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("all live voters should agree on a leader")
    }
}

fn publish(seq: u64) -> Command {
    Command::Publish {
        subject: "events.test".into(),
        headers: format!("NATS/1.0\r\nNats-Msg-Id: event-{seq}\r\n\r\n").into_bytes(),
        payload: vec![seq as u8, 0, 255],
    }
}
fn get(sequence: u64) -> Command {
    Command::Get {
        name: "R".into(),
        sequence,
    }
}

async fn write(node: &Node, ns: u64, operation: Command) -> (u64, u64, Value) {
    let r = timeout(
        Duration::from_secs(5),
        node.client_write(Request {
            proposed_ns: ns,
            operation,
        }),
    )
    .await
    .expect("client write timed out")
    .expect("committed operation");
    let id = r.log_id;
    (
        id.committed_leader_id().term,
        id.index(),
        r.data.result.unwrap().unwrap(),
    )
}

async fn caught_up(machines: &mut BTreeMap<u64, Machine>, index: u64) -> Snapshot {
    timeout(Duration::from_secs(5), async {
        loop {
            let mut ready = true;
            for sm in machines.values_mut() {
                if !sm
                    .applied_state()
                    .await
                    .unwrap()
                    .0
                    .is_some_and(|id| id.index() == index)
                {
                    ready = false;
                }
            }
            if ready {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("replica application watermark");
    let mut images = Vec::new();
    for sm in machines.values_mut() {
        let snap = sm
            .get_snapshot_builder()
            .await
            .build_snapshot()
            .await
            .unwrap();
        assert_eq!(snap.meta.last_log_id.as_ref().unwrap().index(), index);
        images.push(snap);
    }
    for pair in images.windows(2) {
        assert_eq!(pair[0].meta, pair[1].meta);
        assert_eq!(pair[0].snapshot, pair[1].snapshot);
    }
    images.pop().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicated_stream_survives_graceful_leader_change() {
    exercise_cluster(Scenario::Ordinary).await;
}

/// A fresh voter cannot replay a prefix that the leader has already purged.
/// Require actual snapshot transfer and committed suffix application before
/// the original leader stops. The new voter is then necessary for quorum.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_voter_installs_snapshot_then_applies_suffix_and_votes() {
    exercise_cluster(Scenario::LateVoter).await;
}

/// The restored voter must itself be able to lead, not merely acknowledge
/// a different successor's writes. No promotion or membership change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_voter_leads_and_serves_committed_stream() {
    exercise_cluster(Scenario::RestoredLeader).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scenario {
    Ordinary,
    LateVoter,
    RestoredLeader,
}

async fn exercise_cluster(scenario: Scenario) {
    let late_voter = scenario != Scenario::Ordinary;
    let bus = Bus::default();
    let mut config = Config {
        heartbeat_interval: 65,
        election_timeout_min: 420,
        election_timeout_max: 800,
        enable_pre_vote: Some(true),
        ..Config::default()
    };
    if late_voter {
        config.purge_batch_size = 1;
        config.max_in_snapshot_log_to_keep = 0;
    }
    let config = Arc::new(config.validate().unwrap());
    let mut machines = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(id, BasicNode::new(format!("local-{id}")));
        if !late_voter || id < 3 {
            let (_, sm) = bus.start(id, &config).await;
            machines.insert(id, sm);
        }
    }
    let first = bus.0.lock().unwrap()[&1].clone();
    first.initialize(nodes).await.unwrap();
    let (leader, writer) = bus.elected().await;
    let (_, _, create) = write(
        &writer,
        10,
        Command::Create {
            name: "R".into(),
            config: json!({
                "name":"R","subjects":["events.*"],"storage":"file","num_replicas":3
            }),
        },
    )
    .await;
    assert_eq!(create["config"]["num_replicas"], 3);
    let (term, pos, ack) = write(&writer, 20, publish(1)).await;
    assert_eq!(ack["seq"], 1);
    let old = caught_up(&mut machines, pos).await;
    if late_voter {
        let limit = Some(Duration::from_secs(8));
        let prefix = old.meta.last_log_id.clone().unwrap();
        writer.trigger().snapshot().await.unwrap();
        writer
            .wait(limit)
            .snapshot(prefix.clone(), "leader snapshot")
            .await
            .unwrap();
        writer
            .wait(limit)
            .purged(Some(prefix.clone()), "no prefix left to replay")
            .await
            .unwrap();

        let (_, suffix, ack) = write(&writer, 25, publish(2)).await;
        assert_eq!(ack["seq"], 2);
        assert!(suffix > pos);
        let (late, mut state) = bus.start(3, &config).await;
        late.wait(limit)
            .snapshot(prefix, "new voter received the exact compacted prefix")
            .await
            .unwrap();
        // Inspect the stored image before caught_up builds any local snapshots.
        let installed = state.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(installed.meta, old.meta);
        assert_eq!(installed.snapshot, old.snapshot);
        machines.insert(3, state);
        let full = caught_up(&mut machines, suffix).await;
        assert_ne!(full.snapshot, installed.snapshot);
        assert_eq!(full.meta.last_membership, installed.meta.last_membership);
        eprintln!(
            "voter 3 installed compacted prefix {pos}, applied suffix {suffix}, matched 3 images"
        );
    }
    if scenario == Scenario::RestoredLeader {
        // Disable only the other survivor's campaign. It still votes and
        // must acknowledge the restored leader's writes to form a quorum.
        let other = match leader {
            1 => 2,
            2 => 1,
            _ => panic!("the original leader predates node 3"),
        };
        bus.0.lock().unwrap()[&other].runtime_config().elect(false);
    }
    bus.stop(leader).await;
    machines.remove(&leader);
    let (next, writer) = bus.elected().await;
    assert_ne!(leader, next);
    if scenario == Scenario::RestoredLeader {
        assert_eq!(next, 3, "the snapshot recipient must serve the requests");
    }
    let (next_term, _, read) = write(&writer, 15, get(1)).await;
    assert!(next_term > term);
    assert_eq!(read["message"]["data"], "AQD/");
    assert_eq!(read["message"]["subject"], "events.test");
    let (_, _, duplicate) = write(&writer, 30, publish(1)).await;
    assert_eq!(duplicate["duplicate"], true);
    assert_eq!(duplicate["seq"], 1);
    let seq = if late_voter {
        let (_, _, read) = write(&writer, 32, get(2)).await;
        assert_eq!(read["message"]["data"], "AgD/");
        let (_, _, ack) = write(&writer, 35, publish(2)).await;
        assert_eq!(ack["duplicate"], true);
        assert_eq!(ack["seq"], 2);
        3
    } else {
        2
    };
    let (_, _, ack) = write(&writer, 40, publish(seq)).await;
    assert_eq!(ack["seq"], seq);
    let (_, last, read) = write(&writer, 50, get(seq)).await;
    assert_eq!(
        read["message"]["data"],
        if late_voter { "AwD/" } else { "AgD/" }
    );
    let new = caught_up(&mut machines, last).await;
    let mut restored = Machine::default();
    restored
        .install_snapshot(&new.meta, new.snapshot.clone())
        .await
        .unwrap();
    assert!(restored
        .install_snapshot(&old.meta, old.snapshot)
        .await
        .is_err());
    assert_eq!(
        restored.applied_state().await.unwrap().0,
        new.meta.last_log_id
    );
    assert_eq!(
        restored
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap()
            .snapshot,
        new.snapshot
    );
    eprintln!("{scenario:?}: committed position {term}:{pos} -> {next_term}:{last}, leader {leader} -> {next}, first 3 then 2 matching application images");
    for id in machines.keys() {
        bus.stop(*id).await;
    }
}
