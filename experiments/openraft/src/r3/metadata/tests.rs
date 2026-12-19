// SPDX-License-Identifier: Apache-2.0
use super::super::{route_rpc::Bus, Kind, Scope};
use super::*;
use nats_openraft_apply::Membership;
use nkeys::KeyPair;
use openraft::{
    alias::{MembershipOf, VoteOf},
    BasicNode, RaftMetrics, ServerState,
};
use serde_json::json;
use std::sync::Arc;

#[test]
fn metadata_excludes_every_mutation_and_fetch() {
    let info = Query::from_command(&Command::Info { name: "S".into() }).unwrap();
    assert_eq!(info.stream, "S");
    assert!(info.consumer.is_none());
    let consumer = |op| Command::Consumer {
        stream: "S".into(),
        name: "AUDIT".into(),
        op,
    };
    let info = Query::from_command(&consumer(ConsumerOp::Info)).unwrap();
    assert_eq!(info.stream, "S");
    assert_eq!(info.consumer.as_deref(), Some("AUDIT"));
    for op in [
        Command::Create {
            name: "S".into(),
            config: json!({}),
        },
        Command::Delete { name: "S".into() },
        Command::Get {
            name: "S".into(),
            sequence: 1,
        },
        Command::Publish {
            subject: "orders".into(),
            headers: vec![],
            payload: vec![1],
        },
        consumer(ConsumerOp::Create { config: json!({}) }),
        consumer(ConsumerOp::CreateRequest { config: json!({}) }),
        consumer(ConsumerOp::CreateDurable { config: json!({}) }),
        consumer(ConsumerOp::Delete),
        consumer(ConsumerOp::Pull),
        consumer(ConsumerOp::ResumePull { created: 12 }),
        consumer(ConsumerOp::Ack {
            token: String::new(),
        }),
    ] {
        assert!(Query::from_command(&op).is_none());
    }
}

#[test]
fn metadata_requires_the_committed_vote_and_pinned_roster() {
    let keys = [(); 3].map(|_| KeyPair::new_server());
    let mut map = PeerMap {
        local: 1,
        group: "full-v1:local-v1:fixture".into(),
        routed: Some(Arc::new(Bus::default())),
        forward: true,
        scope: Some(Arc::new(Scope {
            cluster: "triple".into(),
            names: (1..=3).map(|i| (i, i.to_string())).collect(),
            stream: None,
        })),
        own: Arc::new(KeyPair::from_public_key(&keys[0].public_key()).unwrap()),
        trusted: Arc::new((1..=3).zip(keys).collect()),
        members: Arc::new(
            (1..=3)
                .map(|i| (i, BasicNode::new(i.to_string())))
                .collect(),
        ),
    };
    let mut m = RaftMetrics::<Kind>::new_initial(1);
    let epoch = Leader { id: 2, term: 4 };
    m.state = ServerState::Follower;
    m.current_term = epoch.term;
    m.current_leader = Some(epoch.id);
    m.last_applied = Some(Id::new_term_index(4, 9));
    m.membership_config = Arc::new(Membership::new(
        Some(Id::new_term_index(0, 0)),
        MembershipOf::<Kind>::new_with_defaults(vec![(1..=3).collect()], 1..=3),
    ));
    m.committed_membership_config = m.membership_config.clone();
    for vote in [
        VoteOf::<Kind>::new(4, 2),
        VoteOf::<Kind>::new_committed(3, 2),
        VoteOf::<Kind>::new_committed(4, 3),
    ] {
        m.vote = vote;
        assert!(identify(&m, &map).is_none());
    }
    m.vote = VoteOf::<Kind>::new_committed(4, 2);
    assert_eq!(identify(&m, &map), Some(epoch));
    let id = |i| Id::new_term_index(4, i);
    let last = id(10);
    assert_eq!(progress::observed(&m, &map, epoch, last), None);
    m.local_committed = Some(id(8));
    assert_eq!(progress::observed(&m, &map, epoch, last), None);
    m.local_committed = Some(id(10));
    assert_eq!(progress::observed(&m, &map, epoch, id(8)), None);
    assert_eq!(progress::observed(&m, &map, epoch, last), Some(id(9)));
    let other = Leader { id: 3, ..epoch };
    assert_eq!(progress::observed(&m, &map, other, last), None);
    m.last_applied = Some(Id::new_term_index(3, 9));
    assert_eq!(progress::observed(&m, &map, epoch, last), None);
    m.state = ServerState::Leader;
    assert!(identify(&m, &map).is_none());
    m.current_leader = Some(1);
    m.vote = VoteOf::<Kind>::new_committed(4, 1);
    assert_eq!(identify(&m, &map), Some(Leader { id: 1, term: 4 }));
    map.forward = false;
    assert!(identify(&m, &map).is_none());
    map.forward = true;
    let original = map.scope.take();
    assert!(identify(&m, &map).is_none());
    map.scope = original;
    Arc::make_mut(map.scope.as_mut().unwrap()).stream = Some("other".into());
    assert!(identify(&m, &map).is_none());
    Arc::make_mut(map.scope.as_mut().unwrap()).stream = None;
    map.trusted = Arc::new(Default::default());
    assert!(identify(&m, &map).is_none());
}

#[test]
fn metadata_checks_authority_and_the_exact_returned_image() {
    let current = Leader { id: 2, term: 4 };
    let floor = Position { term: 4, index: 9 };
    let at = |term, index| Position { term, index };
    for seen in [
        None,
        Some(Leader { id: 3, ..current }),
        Some(Leader { term: 5, ..current }),
    ] {
        assert!(!current.current(seen));
        assert!(current.finish(seen, 5).is_none());
        assert!(current.authorize(Some(floor), seen).is_none());
    }
    assert!(current.authorize(None, Some(current)).is_none());
    assert_eq!(current.finish(Some(current), 5), Some(5));
    for invalid in [at(3, 12), at(5, 9)] {
        assert!(current.authorize(Some(invalid), Some(current)).is_none());
        assert!(!floor.covered_by(invalid, true));
    }
    assert_eq!(current.authorize(Some(floor), Some(current)), Some(floor));
    assert!(!floor.covered_by(at(4, 8), true));
    assert!(!floor.covered_by(at(4, 10), false));
    assert!(floor.covered_by(floor, true));
    assert!(floor.covered_by(at(4, 10), true));
}

#[test]
fn metadata_never_uses_a_prior_session_prior_request_or_the_read_floor_for_a_newer_result() {
    let p = |term, index| Position { term, index };
    let floor = p(4, 9);
    let through = p(4, 10);
    assert!(floor.covered_by(through, true));
    assert!(!through.reported_by(floor, 20, 21, true));
    assert!(!through.reported_by(p(3, 12), 20, 21, true));
    assert!(!through.reported_by(through, 20, 21, false));
    for sent in [0, 19, 20] {
        assert!(!through.reported_by(through, 20, sent, true));
    }
    assert!(through.reported_by(through, 20, 21, true));
    assert!(through.reported_by(p(4, 11), 20, 22, true));
}

#[test]
fn metadata_optional_receipt_preserves_the_original_match_and_never_infers_application() {
    use super::super::{AppendResult, AppendWire, Matched};
    #[derive(Deserialize)]
    enum Original {
        Accepted(Option<Id>),
    }
    let id = |i| Id::new_term_index(4, i);
    let legacy = json!({"Accepted":id(10)});
    let bare = AppendWire::from(Ok(Some(id(10))));
    assert_eq!(serde_json::to_value(bare).unwrap(), legacy);
    for input in [legacy, json!({"Accepted":null})] {
        assert_eq!(progress::decode(4, &input), None);
        let _: AppendWire = serde_json::from_value(input).unwrap();
    }
    for applied in [id(9), id(10), id(11), Id::new_term_index(3, 9)] {
        let wire = serde_json::to_value(AppendWire::Accepted(Some(Matched {
            matched: id(10),
            applied: Some(applied),
        })))
        .unwrap();
        let Original::Accepted(original) = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(original, Some(id(10)));
        let decoded: AppendWire = serde_json::from_value(wire.clone()).unwrap();
        let result: AppendResult<Kind> = decoded.into();
        assert_eq!(result.unwrap(), original);
        assert_eq!(progress::decode(5, &wire), None);
        let expected = [id(9), id(10)].contains(&applied).then_some(applied);
        assert_eq!(progress::decode(4, &wire), expected);
    }
}
