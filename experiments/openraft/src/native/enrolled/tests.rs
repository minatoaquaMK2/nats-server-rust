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
