// SPDX-License-Identifier: Apache-2.0
//! Exercise the real admission predicates, applied machine and durable log
//! without a broker process or live peer network.
use super::*;
use crate::{
    native::transport::{confirm_term, enrolled_target},
    Id, Kind, Membership, Request,
};
use openraft::{
    alias::{EntryOf, MembershipOf, VoteOf},
    entry::RaftEntry,
    storage::{IOFlushed, RaftLogStorage, RaftStateMachine},
    type_config::TypeConfigExt,
    RaftMetrics, ServerState,
};
use serde_json::json;
use std::{cell::Cell, time::Duration};

fn map() -> PeerMap {
    let keys = [(); 3].map(|_| KeyPair::new_server());
    PeerMap {
        local: 1,
        group: "full-v1:local-v1:fixture".into(),
        own: Arc::new(KeyPair::from_public_key(&keys[0].public_key()).unwrap()),
        trusted: Arc::new((1..=3).zip(keys).collect()),
        members: Arc::new(
            (1..=3)
                .map(|i| (i, BasicNode::new(format!("127.0.0.1:500{i}"))))
                .collect(),
        ),
        forward: true,
        routed: Some(Arc::new(Bus::default())),
        scope: None,
    }
}

fn id(i: u64) -> Id {
    Id::new_term_index(u64::from(i != 0), i)
}

fn voters(ids: &[u64]) -> MembershipOf<Kind> {
    MembershipOf::<Kind>::new_with_defaults(
        vec![ids.iter().copied().collect()],
        ids.iter().copied(),
    )
}

fn metrics(ids: &[u64]) -> RaftMetrics<Kind> {
    let mut state = RaftMetrics::<Kind>::new_initial(1);
    state.state = ServerState::Follower;
    state.current_leader = Some(2);
    state.current_term = 8;
    state.last_applied = Some(id(2));
    state.membership_config = Arc::new(Membership::new(Some(id(0)), voters(ids)));
    state.committed_membership_config = state.membership_config.clone();
    state
}

#[test]
fn only_a_running_applied_three_voter_group_can_attempt_a_barrier() {
    let mut profile = map();
    let full = metrics(&[1, 2, 3]);
    assert_eq!(enrolled_target(&full, &profile), Some((2, 8)));
    for missing in [vec![], vec![1, 2], vec![1, 2, 4]] {
        let other = if missing.is_empty() {
            Arc::new(Membership::default())
        } else {
            Arc::new(Membership::new(Some(id(0)), voters(&missing)))
        };
        for effective in [true, false] {
            let mut partial = full.clone();
            if effective {
                partial.membership_config = other.clone();
            } else {
                partial.committed_membership_config = other.clone();
            }
            assert_eq!(enrolled_target(&partial, &profile), None);
        }
    }
    let mut state = full.clone();
    state.last_applied = None;
    assert_eq!(enrolled_target(&state, &profile), None);
    for leader in [None, Some(4)] {
        let mut state = full.clone();
        state.current_leader = leader;
        assert_eq!(enrolled_target(&state, &profile), None);
    }
    for role in [
        ServerState::Shutdown,
        ServerState::Learner,
        ServerState::Candidate,
        ServerState::Leader,
    ] {
        let mut stale = full.clone();
        stale.state = role;
        assert_eq!(
            enrolled_target(&stale, &profile),
            None,
            "inconsistent Raft role {role:?}"
        );
    }
    let mut leader = full.clone();
    leader.current_leader = Some(1);
    assert_eq!(enrolled_target(&leader, &profile), None);
    leader.state = ServerState::Leader;
    assert_eq!(enrolled_target(&leader, &profile), Some((1, 8)));
    leader.id = 2;
    assert_eq!(enrolled_target(&leader, &profile), None);
    profile.members = Arc::new(
        profile
            .members
            .iter()
            .take(2)
            .map(|(&i, n)| (i, n.clone()))
            .collect(),
    );
    assert_eq!(enrolled_target(&metrics(&[1, 2]), &profile), None);
    let mut other = map();
    other.routed = None;
    assert_eq!(enrolled_target(&full, &other), None);
    other = map();
    other.group = "full-v1:native-v2:fixed".into();
    assert_eq!(enrolled_target(&full, &other), None);
}

#[tokio::test]
async fn each_admission_needs_its_own_successful_same_term_barrier() {
    let target = (2, 8);
    let current = Cell::new(Some(target));
    let calls = Cell::new(0);
    for (before, after, result, admitted) in [
        (Some(target), Some(target), true, true),
        (Some(target), Some(target), false, false),
        (Some(target), Some((2, 9)), true, false),
        (Some(target), Some((3, 8)), true, false),
        (Some(target), None, true, false),
        (None, Some(target), true, false),
        (Some((1, 8)), Some(target), true, false),
    ] {
        current.set(before);
        let old = calls.get();
        let decision = confirm_term(target, || current.get(), async {
            calls.set(calls.get() + 1);
            current.set(after);
            result
        })
        .await;
        assert_eq!(decision, admitted);
        assert_eq!(calls.get() - old, usize::from(before == Some(target)));
    }
}

fn create(name: &str, pattern: &str) -> Command {
    Command::Create {
        name: name.into(),
        config: json!({"name":name,"storage":"file","subjects":[pattern],"num_replicas":3}),
    }
}

fn app(index: u64, operation: Command) -> EntryOf<Kind> {
    EntryOf::<Kind>::new_normal(
        id(index),
        Request {
            proposed_ns: index,
            operation,
        },
    )
}

#[tokio::test]
async fn subject_view_tracks_successful_apply_and_restore_only() {
    use openraft::RaftSnapshotBuilder;
    let mut machine = crate::Machine::catalog();
    let mut subjects = machine.0.lock().await.subjects.subscribe();
    let original = subjects.borrow().clone();
    let append = |i, cmd| futures_util::stream::iter([Ok((app(i, cmd), None))]);
    machine
        .apply(append(0, create("ORDERS", "orders.>")))
        .await
        .unwrap();
    assert!(subjects.has_changed().unwrap());
    let applied = subjects.borrow_and_update().clone();
    assert!(!original.matches("orders.new"));
    assert!(applied.matches("orders.new") && !applied.matches("orders"));
    assert!(!applied.matches("$JS.API.INFO"));
    machine
        .apply(append(1, create("INVALID", "*.all")))
        .await
        .unwrap();
    assert!(!subjects.has_changed().unwrap());
    assert!(!subjects.borrow().matches("rpc.all"));
    let snapshot = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let mut recovered = crate::Machine::catalog();
    let restored = recovered.0.lock().await.subjects.subscribe();
    recovered
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    assert!(restored.borrow().matches("orders.new"));
    assert!(!restored.borrow().matches("rpc.all"));
}

#[tokio::test]
async fn metadata_observes_the_same_applied_prefix_as_the_checkpoint() {
    use openraft::RaftSnapshotBuilder;
    let mut machine = crate::Machine::catalog();
    assert!(machine.catalog_info("S", None, 0).await.is_none());
    let member = EntryOf::<Kind>::new_membership(id(0), voters(&[1, 2, 3]));
    let entries = [member, app(1, create("S", "orders.>"))];
    let batch =
        |items: Vec<_>| futures_util::stream::iter(items.into_iter().map(|e| Ok((e, None))));
    machine.apply(batch(entries.into())).await.unwrap();
    let (before, members) = machine.applied_state().await.unwrap();
    let observe = machine.clone();
    let mut writer = machine.clone();
    let reads = async move {
        for _ in 0..80 {
            let (through, roster, result) = observe.catalog_info("S", None, 60).await.unwrap();
            let n = result.unwrap()["state"]["messages"].as_u64().unwrap();
            assert_eq!(through, id(n + 1));
            assert_eq!(roster, members);
            tokio::task::yield_now().await;
        }
    };
    let writes = async move {
        for index in 2..=21 {
            let publish = Command::Publish {
                subject: "orders.one".into(),
                headers: vec![],
                payload: vec![index as u8],
            };
            writer
                .apply(batch(vec![app(index, publish)]))
                .await
                .unwrap();
            tokio::task::yield_now().await;
        }
    };
    assert_eq!(before, Some(id(1)));
    tokio::join!(reads, writes);
    let snapshot = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let mut cold = crate::Machine::catalog();
    cold.install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    let report = cold.catalog_info("S", None, 50).await.unwrap();
    assert_eq!(report.0, id(21));
    assert_eq!(report.2.unwrap()["state"]["messages"], 20);
    assert_eq!(
        cold.applied_state().await.unwrap(),
        machine.applied_state().await.unwrap()
    );
}

async fn replay_log(dir: &Path, profile: &PeerMap, members: &[u64]) -> durable::Store {
    let mut log = durable::Store::open(dir, 1, &profile.group, true).unwrap();
    log.save_vote(&VoteOf::<Kind>::new_committed(1, 1))
        .await
        .unwrap();
    let (tx, rx) = Kind::oneshot();
    log.append(
        [
            EntryOf::<Kind>::new_membership(id(0), voters(members)),
            app(1, create("ORDERS", "orders.>")),
            app(2, create("UNCOMMITTED", "later.*")),
        ],
        IOFlushed::signal(tx),
    )
    .await
    .unwrap();
    rx.await.unwrap().unwrap();
    log.save_committed(Some(id(1))).await.unwrap();
    drop(log);
    durable::Store::open(dir, 1, &profile.group, false).unwrap()
}

#[tokio::test]
async fn replayed_catalog_classifies_errors_but_cannot_authorize_a_read_or_write() {
    let root = tempfile::tempdir().unwrap();
    let profile = map();
    let log = replay_log(root.path(), &profile, &[1, 2, 3]).await;
    let mut prepared = build(profile, log.clone(), false).await.unwrap();
    let (applied, _) = prepared.machine.applied_state().await.unwrap();
    assert_eq!(applied, Some(id(1)));
    let client = prepared.client();
    let known = client.known_subjects().await;
    assert!(known.borrow().matches("orders.new"));
    assert!(!known.borrow().matches("later.a"));
    prepared.node.run();
    for cmd in [
        Command::Info {
            name: "ORDERS".into(),
        },
        Command::Publish {
            subject: "orders.new".into(),
            headers: vec![],
            payload: vec![1],
        },
    ] {
        let result = tokio::time::timeout(Duration::from_secs(2), client.submit_local(cmd))
            .await
            .unwrap();
        assert!(matches!(result, IngressReply::Unresolved));
    }
    prepared.node.try_shutdown().await.unwrap();
    let mut log = log;
    assert_eq!(log.read_committed().await.unwrap(), Some(id(1)));
    assert_eq!(log.get_log_state().await.unwrap().last_log_id, Some(id(2)));
}

#[tokio::test]
async fn original_image_with_different_committed_members_cannot_start() {
    let root = tempfile::tempdir().unwrap();
    let profile = map();
    let log = replay_log(root.path(), &profile, &[1, 2, 4]).await;
    let error = build(profile, log, false)
        .await
        .err()
        .expect("wrong voters were admitted");
    assert!(
        error
            .to_string()
            .contains("local replay does not cover committed group"),
        "{error}"
    );
}

#[tokio::test]
async fn read_only_preflight_checks_the_original_voter_group_and_bytes() {
    let folder = tempfile::tempdir().unwrap();
    let profile = map();
    let store = replay_log(folder.path(), &profile, &[1, 2, 3]).await;
    let path = folder.path().join("raft.full");
    let bytes = std::fs::read(&path).unwrap();
    let inspect = |voter, group: &str| durable::Image::initialized(folder.path(), voter, group);
    assert!(inspect(1, &local_group("fixture")).is_ok());
    assert!(inspect(2, &profile.group).is_err());
    assert!(inspect(1, &local_group("foreign")).is_err());
    assert_eq!(bytes, std::fs::read(&path).unwrap());
    drop(store);
    let mut corrupted = bytes;
    *corrupted.last_mut().unwrap() ^= 1;
    std::fs::write(&path, &corrupted).unwrap();
    assert!(inspect(1, &profile.group).is_err());
    assert_eq!(corrupted, std::fs::read(&path).unwrap());
}
#[tokio::test]
async fn a_flushed_consumer_ack_advances_replay_only_at_the_commit_watermark() {
    use nats_rust_jetstream::replica::ConsumerOp;
    use openraft::StorageHelper;

    let dir = tempfile::tempdir().unwrap();
    let profile = map();
    let open = |fresh| durable::Store::open(dir.path(), 1, &profile.group, fresh).unwrap();
    let mut log = open(true);
    log.save_vote(&VoteOf::<Kind>::new_committed(1, 1))
        .await
        .unwrap();
    let work = |op| Command::Consumer {
        stream: "ORDERS".into(),
        name: "WORK".into(),
        op,
    };
    let ack = work(ConsumerOp::Ack {
        token: "$JS.ACK.ORDERS.WORK.1.1.1.2.0".into(),
    });
    let (tx, rx) = Kind::oneshot();
    log.append(
        [
            EntryOf::<Kind>::new_membership(id(0), voters(&[1, 2, 3])),
            app(1, create("ORDERS", "orders.>")),
            app(
                2,
                Command::Publish {
                    subject: "orders.a".into(),
                    headers: vec![],
                    payload: vec![0, 255],
                },
            ),
            app(
                3,
                work(ConsumerOp::Create {
                    config: json!({"durable_name":"WORK","ack_policy":"explicit","num_replicas":3}),
                }),
            ),
            app(4, work(ConsumerOp::Pull)),
            app(5, ack.clone()),
            app(6, ack.clone()),
        ],
        IOFlushed::signal(tx),
    )
    .await
    .unwrap();
    rx.await.unwrap().unwrap();
    // A recovered voter must already have a committed membership.
    log.save_committed(Some(id(0))).await.unwrap();
    drop(log);
    for (through, delivered, floor) in [(3, 0, 0), (4, 1, 0), (5, 1, 1), (6, 1, 1)] {
        let mut log = open(false);
        log.save_committed(Some(id(through))).await.unwrap();
        drop(log);
        let mut recovered = open(false);
        let mut machine = crate::Machine::catalog();
        StorageHelper::<Kind, _, _>::new(&mut recovered, &mut machine)
            .with_id(1)
            .get_initial_state()
            .await
            .unwrap();
        assert_eq!(machine.applied_state().await.unwrap().0, Some(id(through)));
        assert_eq!(
            recovered.get_log_state().await.unwrap().last_log_id,
            Some(id(6))
        );
        let report = machine.catalog_startup_evidence().await.unwrap();
        let state = &report["streams"]["ORDERS"]["consumers"]["WORK"];
        assert_eq!(state["delivered"], json!([delivered, delivered]));
        assert_eq!(state["ack_floor"], json!([floor, floor]));
        assert_eq!(state["num_ack_pending"], delivered - floor);
        assert_eq!(state["num_pending"], 1 - delivered);
        assert!(!report.to_string().contains("$JS.ACK."));
    }
    // Replaying a settled delivery still cannot confirm a duplicate without peers.
    let log = open(false);
    let prepared = build(profile, log.clone(), false).await.unwrap();
    let client = prepared.client();
    prepared.node.run();
    for command in [ack, work(ConsumerOp::Pull), work(ConsumerOp::Info)] {
        let result = tokio::time::timeout(Duration::from_secs(2), client.submit_local(command))
            .await
            .unwrap();
        assert!(matches!(result, IngressReply::Unresolved));
    }
    prepared.node.try_shutdown().await.unwrap();
    let mut log = log;
    assert_eq!(log.get_log_state().await.unwrap().last_log_id, Some(id(6)));
}

#[tokio::test]
async fn applied_wakeup_is_a_hint_and_ignores_invalid_publishes() {
    let mut machine = crate::Machine::catalog();
    let mut changes = machine.0.lock().await.subjects.subscribe();
    let append = |i, cmd| futures_util::stream::iter([Ok((app(i, cmd), None))]);
    machine
        .apply(append(0, create("ORDERS", "orders.>")))
        .await
        .unwrap();
    assert!(changes.borrow_and_update().matches("orders.new"));
    let publish = |s: &str| Command::Publish {
        subject: s.into(),
        headers: vec![],
        payload: vec![],
    };
    machine
        .apply(append(1, publish("unrelated")))
        .await
        .unwrap();
    assert!(!changes.has_changed().unwrap());
    machine
        .apply(append(2, publish("orders.new")))
        .await
        .unwrap();
    assert!(
        changes.has_changed().unwrap(),
        "a parked pull needs a wakeup on commit"
    );
    assert!(changes.borrow_and_update().matches("orders.new"));
    machine
        .apply(append(
            3,
            Command::Info {
                name: "ORDERS".into(),
            },
        ))
        .await
        .unwrap();
    assert!(
        !changes.has_changed().unwrap(),
        "reads must not poll the Raft log"
    );
}
#[tokio::test]
async fn a_snapshot_replaces_only_the_exact_applied_prefix_and_reopens_with_its_suffix() {
    use openraft::{RaftLogReader, RaftSnapshotBuilder};
    let root = tempfile::tempdir().unwrap();
    let profile = map();
    let open = |fresh| durable::Store::open(root.path(), 1, &profile.group, fresh).unwrap();
    let mut log = open(true);
    log.save_vote(&VoteOf::<Kind>::new_committed(1, 1))
        .await
        .unwrap();
    let pin = MembershipOf::<Kind>::new(
        vec![[1, 2, 3].into_iter().collect()],
        (*profile.members).clone(),
    )
    .unwrap();
    let (tx, rx) = Kind::oneshot();
    log.append(
        [
            EntryOf::<Kind>::new_membership(id(0), pin),
            app(1, create("ORDERS", "orders.>")),
            app(2, create("LATER", "later.>")),
            app(3, create("TENTATIVE", "tentative.>")),
        ],
        IOFlushed::signal(tx),
    )
    .await
    .unwrap();
    rx.await.unwrap().unwrap();
    log.save_committed(Some(id(1))).await.unwrap();
    assert!(log.purge(id(1)).await.is_err());
    let mut handle = build(map(), log.clone(), false).await.unwrap();
    let snap = handle
        .machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert_eq!(snap.meta.last_log_id, Some(id(1)));
    let path = root.path().join("raft.full");
    let before = std::fs::read(&path).unwrap();
    assert!(log.purge(Id::new_term_index(2, 1)).await.is_err());
    assert!(log.purge(id(2)).await.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    log.purge(id(1))
        .await
        .expect("a persisted exact snapshot must permit purge");
    let state = log.get_log_state().await.unwrap();
    assert_eq!(
        (state.last_purged_log_id, state.last_log_id),
        (Some(id(1)), Some(id(3)))
    );
    assert_eq!(log.try_get_log_entries(..).await.unwrap().len(), 2);
    log.save_committed(Some(id(2))).await.unwrap();
    assert!(log.truncate_after(Some(id(1))).await.is_err());
    assert!(log.save_committed(Some(id(1))).await.is_err());
    handle.node.run();
    handle.node.try_shutdown().await.unwrap();
    drop(handle);
    drop(log);
    let mut log = open(false);
    let mut reopened = build(map(), log.clone(), false).await.unwrap();
    assert_eq!(
        reopened.machine.applied_state().await.unwrap().0,
        Some(id(2))
    );
    let installed = reopened
        .machine
        .get_current_snapshot()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (installed.meta, installed.snapshot),
        (snap.meta, snap.snapshot)
    );
    let known = reopened.client().known_subjects().await;
    assert!(known.borrow().matches("orders.a") && known.borrow().matches("later.a"));
    assert!(!known.borrow().matches("tentative.a"));
    log.truncate_after(Some(id(2))).await.unwrap();
    assert_eq!(log.get_log_state().await.unwrap().last_log_id, Some(id(2)));
    reopened.node.run();
    reopened.node.try_shutdown().await.unwrap();
}
async fn staged_voter(
    dir: &Path,
    voter: u64,
    through: u64,
    group: &str,
) -> (Prepared, durable::Store) {
    let mut profile = map();
    profile.local = voter;
    profile.group = group.to_owned();
    let mut store = durable::Store::open(dir, voter, group, true).unwrap();
    store
        .save_vote(&VoteOf::<Kind>::new_committed(2, 1))
        .await
        .unwrap();
    let membership = MembershipOf::<Kind>::new(
        vec![[1, 2, 3].into_iter().collect()],
        (*profile.members).clone(),
    )
    .unwrap();
    let entries = [
        EntryOf::<Kind>::new_membership(id(0), membership),
        app(1, create("ONE", "one.>")),
        app(2, create("TWO", "two.>")),
    ];
    let (tx, rx) = Kind::oneshot();
    store
        .append(
            entries.into_iter().take(through as usize + 1),
            IOFlushed::signal(tx),
        )
        .await
        .unwrap();
    rx.await.unwrap().unwrap();
    store.save_committed(Some(id(through))).await.unwrap();
    (build(profile, store.clone(), false).await.unwrap(), store)
}

#[tokio::test]
async fn a_received_snapshot_is_durable_before_reply_even_without_a_following_append() {
    use openraft::{RaftLogReader, RaftSnapshotBuilder};
    let sender = tempfile::tempdir().unwrap();
    let receiver = tempfile::tempdir().unwrap();
    let group = map().group;
    let (mut source, _) = staged_voter(sender.path(), 1, 2, &group).await;
    let (mut target, mut log) = staged_voter(receiver.path(), 2, 1, &group).await;
    let mut snapshot = source
        .machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let before = target.client().known_subjects().await;
    assert!(!before.borrow().matches("two.order"));
    let expected = snapshot.meta.clone();
    let bytes = std::mem::take(&mut snapshot.snapshot);
    target
        .machine
        .install_snapshot(&expected, bytes.clone())
        .await
        .unwrap();
    assert!(before.borrow().matches("two.order"));
    assert_eq!(
        log.read_committed().await.unwrap(),
        Some(id(2)),
        "install returned before durable commit"
    );
    assert_eq!(
        log.read_vote().await.unwrap(),
        Some(VoteOf::<Kind>::new_committed(2, 1))
    );
    assert_eq!(
        log.get_log_state().await.unwrap().last_purged_log_id,
        Some(id(2))
    );
    assert!(log.try_get_log_entries(..).await.unwrap().is_empty());
    assert_eq!(log.get_log_state().await.unwrap().last_log_id, Some(id(2)));
    target.node.run();
    target.node.try_shutdown().await.unwrap();
    drop(target);
    drop(log);
    let store = durable::Store::open(receiver.path(), 2, &group, false).unwrap();
    let mut profile = map();
    profile.local = 2;
    let mut replay = build(profile, store.clone(), false).await.unwrap();
    assert_eq!(replay.machine.applied_state().await.unwrap().0, Some(id(2)));
    let restored = replay
        .machine
        .get_current_snapshot()
        .await
        .unwrap()
        .unwrap();
    assert_eq!((restored.meta, restored.snapshot), (expected, bytes));
    let mut store = store;
    store.purge(id(2)).await.unwrap();
    store.truncate_after(Some(id(2))).await.unwrap();
    let (tx, rx) = Kind::oneshot();
    store
        .append([app(3, create("MORE", "more.>"))], IOFlushed::signal(tx))
        .await
        .unwrap();
    rx.await.unwrap().unwrap();
    assert_eq!(store.try_get_log_entries(3..4).await.unwrap().len(), 1);
    assert_eq!(store.read_committed().await.unwrap(), Some(id(2)));
    for p in [source, replay] {
        p.node.run();
        p.node.try_shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn an_identical_voter_set_in_another_roster_cannot_supply_a_checkpoint() {
    use openraft::RaftSnapshotBuilder;
    let sender = tempfile::tempdir().unwrap();
    let receiver = tempfile::tempdir().unwrap();
    let (mut source, _) = staged_voter(sender.path(), 1, 2, &local_group("other")).await;
    let (mut target, mut log) = staged_voter(receiver.path(), 2, 1, &map().group).await;
    let path = receiver.path().join("raft.full");
    let before = std::fs::read(&path).unwrap();
    let snapshot = source
        .machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    assert!(
        target
            .machine
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .is_err(),
        "foreign roster was allowed to replace local state"
    );
    assert_eq!(before, std::fs::read(path).unwrap());
    assert_eq!(target.machine.applied_state().await.unwrap().0, Some(id(1)));
    assert_eq!(log.read_committed().await.unwrap(), Some(id(1)));
    assert!(!target
        .client()
        .known_subjects()
        .await
        .borrow()
        .matches("two.x"));
    for p in [source, target] {
        p.node.run();
        p.node.try_shutdown().await.unwrap();
    }
}
#[tokio::test]
async fn restart_reclaims_a_saturated_legacy_prefix_but_keeps_the_uncommitted_tail() {
    use openraft::RaftLogReader;
    let root = tempfile::tempdir().unwrap();
    let (prepared, mut log) = staged_voter(root.path(), 1, 1, &map().group).await;
    prepared.node.run();
    prepared.node.try_shutdown().await.unwrap();
    drop(prepared);
    let mut commands = (2..4095)
        .map(|i| EntryOf::<Kind>::new_blank(id(i)))
        .collect::<Vec<_>>();
    commands.push(app(4095, create("TENTATIVE", "later.>")));
    log.append(commands, IOFlushed::noop()).await.unwrap();
    log.save_committed(Some(id(4094))).await.unwrap();
    let vote = log.read_vote().await.unwrap();
    drop(log);
    let file = root.path().join("raft.full");
    let bytes = std::fs::read(&file).unwrap();
    assert_eq!(&bytes[..8], b"NR3FULL1");
    durable::Image::initialized(root.path(), 1, &map().group).unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    let mut log = durable::Store::open(root.path(), 1, &map().group, false).unwrap();
    let mut node = build(map(), log.clone(), false).await.unwrap();
    assert_eq!(
        node.machine.applied_state().await.unwrap().0,
        Some(id(4094))
    );
    assert_eq!(log.read_committed().await.unwrap(), Some(id(4094)));
    assert_eq!(log.read_vote().await.unwrap(), vote);
    let state = log.get_log_state().await.unwrap();
    assert_eq!(
        state.last_purged_log_id,
        Some(id(4094)),
        "full old voter has no room to elect"
    );
    assert_eq!(state.last_log_id, Some(id(4095)));
    assert_eq!(log.try_get_log_entries(..).await.unwrap().len(), 1);
    let known = node.client().known_subjects().await;
    assert!(known.borrow().matches("one.a") && !known.borrow().matches("later.a"));
    log.append([EntryOf::<Kind>::new_blank(id(4096))], IOFlushed::noop())
        .await
        .unwrap();
    node.node.run();
    node.node.try_shutdown().await.unwrap();
}

#[tokio::test]
async fn byte_pressure_replays_only_committed_messages_before_election() {
    let root = tempfile::tempdir().unwrap();
    let (prepared, mut log) = staged_voter(root.path(), 1, 1, &map().group).await;
    prepared.node.run();
    prepared.node.try_shutdown().await.unwrap();
    drop(prepared);
    let rows = (2..=10).map(|i| {
        app(
            i,
            Command::Publish {
                subject: "one.data".into(),
                headers: vec![],
                payload: vec![254; 96 * 1024],
            },
        )
    });
    log.append(rows, IOFlushed::noop()).await.unwrap();
    log.save_committed(Some(id(9))).await.unwrap();
    let mut node = build(map(), log.clone(), false).await.unwrap();
    assert_eq!(node.machine.applied_state().await.unwrap().0, Some(id(9)));
    let state = log.get_log_state().await.unwrap();
    assert_eq!(
        state.last_purged_log_id,
        Some(id(9)),
        "byte-heavy prefix was not reduced"
    );
    assert_eq!(state.last_log_id, Some(id(10)));
    let restored = node.machine.catalog_startup_evidence().await.unwrap();
    assert_eq!(restored["streams"]["ONE"]["last_seq"], 8);
    node.node.run();
    node.node.try_shutdown().await.unwrap();
}
mod snapshot;
