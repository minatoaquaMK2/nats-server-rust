// SPDX-License-Identifier: Apache-2.0
use super::super::{route_rpc::Bus, Scope};
use super::*;
use nats_openraft_apply::Membership;
use nkeys::KeyPair;
use openraft::{
    alias::{MembershipOf, VoteOf},
    BasicNode,
};
use std::{sync::Arc, task::Poll};
use tokio::{sync::oneshot, time::timeout};

fn group() -> (PeerMap, RaftMetrics<Kind>) {
    let keys = [(); 3].map(|_| KeyPair::new_server());
    let map = PeerMap {
        routed: Some(Arc::new(Bus::default())),
        local: 1,
        forward: true,
        scope: Some(Arc::new(Scope {
            cluster: "triple".into(),
            stream: None,
            names: (1..=3).map(|n| (n, n.to_string())).collect(),
        })),
        group: "fixed".into(),
        own: Arc::new(KeyPair::from_public_key(&keys[0].public_key()).unwrap()),
        trusted: Arc::new((1..=3).zip(keys).collect()),
        members: Arc::new(
            (1..=3)
                .map(|n| (n, BasicNode::new(n.to_string())))
                .collect(),
        ),
    };
    let mut m = RaftMetrics::<Kind>::new_initial(1);
    m.state = ServerState::Follower;
    m.vote = VoteOf::<Kind>::new_committed(7, 2);
    m.current_leader = Some(2);
    m.current_term = 7;
    m.last_applied = Some(Id::new_term_index(7, 20));
    m.local_committed = m.last_applied;
    m.last_log_index = Some(20);
    m.membership_config = Arc::new(Membership::new(
        Some(Id::new_term_index(1, 1)),
        MembershipOf::<Kind>::new_with_defaults(vec![(1..=3).collect()], 1..=3),
    ));
    m.committed_membership_config = m.membership_config.clone();
    (map, m)
}

#[test]
fn both_followers_require_the_current_committed_vote_and_log() {
    let (mut map, m) = group();
    for target in [1, 3] {
        let request = TransferLeaderRequest::new(m.vote, target, m.last_applied);
        assert!(accepts(&m, &map, 2, &request));
        assert!(!accepts(&m, &map, 3, &request));
    }
    for req in [
        TransferLeaderRequest::new(m.vote, 2, m.last_applied),
        TransferLeaderRequest::new(m.vote, 4, m.last_applied),
        TransferLeaderRequest::new(m.vote, 1, None),
        TransferLeaderRequest::new(m.vote, 1, Some(Id::new_term_index(7, 19))),
        TransferLeaderRequest::new(m.vote, 1, Some(Id::new_term_index(6, 20))),
        TransferLeaderRequest::new(VoteOf::<Kind>::new_committed(6, 2), 1, m.last_applied),
    ] {
        assert!(!accepts(&m, &map, 2, &req));
    }
    let mut changed = m.clone();
    changed.vote = VoteOf::<Kind>::new(7, 2);
    assert_eq!(view(&changed, &map), None);
    changed = m.clone();
    changed.committed_membership_config = Arc::new(Membership::default());
    assert_eq!(view(&changed, &map), None);
    changed = m.clone();
    changed.state = ServerState::Candidate;
    assert_eq!(view(&changed, &map), None);
    changed = m.clone();
    changed.local_committed = None;
    assert_eq!(view(&changed, &map), None);
    changed = m.clone();
    changed.last_applied = Some(Id::new_term_index(6, 19));
    assert_eq!(view(&changed, &map), None);
    map.routed = None;
    assert_eq!(view(&m, &map), None);
}

#[test]
fn old_term_or_queue_success_cannot_certify_the_new_majority() {
    let old = Stamp {
        leader: 1,
        term: 4,
        index: 12,
    };
    let next = Stamp {
        leader: 2,
        term: 5,
        index: 13,
    };
    let plan = Plan::select(1, old, [2, 3], [true; 2], Some(old)).unwrap();
    for votes in [[false, true], [true, false], [false; 2]] {
        assert!(Plan::select(1, old, [2, 3], votes, Some(old)).is_none());
    }
    for peers in [[1, 2], [2, 1], [3, 3]] {
        assert!(Plan::select(1, old, peers, [true; 2], Some(old)).is_none());
    }
    assert!(Plan::select(2, old, [1, 3], [true; 2], Some(old)).is_none());
    assert!(Plan::select(1, old, [2, 3], [true; 2], Some(next)).is_none());
    for stale in [
        old,
        Stamp { leader: 3, ..next },
        Stamp { term: 4, ..next },
        Stamp { index: 12, ..next },
    ] {
        assert!(!plan.elected(stale));
        assert!(!plan.confirmed(next, true, Some(stale)));
    }
    assert!(!plan.confirmed(next, true, None));
    assert!(!plan.confirmed(next, true, Some(Stamp { term: 6, ..next })));
    for inputs in 0..8 {
        let ready = decision::survivors_ready(inputs & 1 != 0, inputs & 2 != 0, inputs & 4 != 0);
        assert_eq!(plan.confirmed(next, ready, Some(next)), inputs == 7);
    }
    assert!(plan.confirmed(next, true, Some(Stamp { index: 14, ..next })));
    assert!(!decision::resume_after(4, None));
    assert!(!decision::resume_after(4, Some(old)));
    assert!(decision::resume_after(4, Some(next)));
}

#[tokio::test]
async fn drain_preserves_inflight_and_holds_later_work_until_a_new_term() {
    let gate = Admission::default();
    let first = gate
        .enter(|_| async { panic!("no pause yet") })
        .await
        .unwrap();
    let draining = gate.prepare(7, Duration::from_secs(1), || true);
    tokio::pin!(draining);
    assert!(matches!(futures_util::poll!(&mut draining), Poll::Pending));
    let (elected, observed) = oneshot::channel();
    let next = gate.enter(|old| async move {
        assert_eq!(old, 7);
        observed.await.unwrap()
    });
    tokio::pin!(next);
    assert!(futures_util::poll!(&mut next).is_pending());
    drop(first);
    assert!(draining.await);
    assert!(gate.armed(7).await);
    assert!(futures_util::poll!(&mut next).is_pending());
    elected.send(true).unwrap();
    let _granted = next.await.unwrap();
}

#[tokio::test]
async fn lost_term_or_timeout_never_grants_the_waiting_request() {
    let gate = Admission::default();
    let ttl = Duration::from_millis(30);
    assert!(!gate.prepare(7, ttl, || false).await);
    assert!(!gate.armed(7).await);
    assert!(gate.prepare(7, ttl, || true).await);
    assert!(!gate.prepare(7, Duration::from_secs(10), || true).await);
    assert!(!gate.armed(6).await);
    assert!(gate.enter(|_| async { false }).await.is_err());
    let stuck = gate.enter(|_| std::future::pending());
    assert!(timeout(Duration::from_secs(1), stuck)
        .await
        .unwrap()
        .is_err());
    assert!(!gate.armed(7).await);
    // A fresh request after expiry goes through normal admission.
    let _fresh = gate
        .enter(|_| async { panic!("stale pause") })
        .await
        .unwrap();
}
