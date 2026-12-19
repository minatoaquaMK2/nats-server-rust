// SPDX-License-Identifier: Apache-2.0
// Compiled inside an isolated copy of the pinned dependency. The queue,
// SendStamp ordering, linearizer, deadline indexes and oneshots are real.
use crate::base::shared_id_generator::SharedIdGenerator;
use crate::core::{PendingRead, PendingReadQueue};
use crate::errors::{ForwardToLeader, LinearizableReadError};
use crate::proposer::{Leader, SendStamp};
use crate::raft::linearizable_read::Linearizer;
use crate::testing::log_id;
use crate::type_config::alias::{InstantOf, OneshotReceiverOf};
use crate::type_config::TypeConfigExt;
use crate::vote::raft_vote::RaftVoteExt;
use crate::{BasicNode, LinearizerOption, Membership, RaftTypeConfig, ReadPolicy, Vote};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

type Rx<C> = OneshotReceiverOf<C, Result<Linearizer<C>, LinearizableReadError<C>>>;

fn put<C>(
    q: &mut PendingReadQueue<C>,
    at: SendStamp<InstantOf<C>>,
    deadline: InstantOf<C>,
    index: u64,
) -> Rx<C>
where
    C: RaftTypeConfig<NodeId = u64, Term = u64>,
{
    let (tx, rx) = C::oneshot();
    let read = Linearizer::new(
        1,
        log_id::<C>(4, 1, 1),
        Some(log_id::<C>(4, 1, index)),
        None,
    );
    q.push(at, PendingRead::new(deadline, read, tx));
    rx
}

fn take<C: RaftTypeConfig>(
    rx: &mut Rx<C>,
) -> Option<Result<Linearizer<C>, LinearizableReadError<C>>> {
    let mut cx = Context::from_waker(Waker::noop());
    match Pin::new(rx).poll(&mut cx) {
        Poll::Pending => None,
        Poll::Ready(r) => Some(r.expect("channel closed")),
    }
}

fn failed<C: RaftTypeConfig>() -> LinearizableReadError<C> {
    LinearizableReadError::ForwardToLeader(ForwardToLeader::empty())
}

// A deterministic cut through the whole path from voter progress to the
// actual per-reader linearizers. Hold the clock fixed. Simulate a worker
// taking just one of sixteen heartbeat notifications. Each possible answer
// can cover a prefix, including the whole burst, but never a subsequent call.
fn prefix<C>()
where
    C: RaftTypeConfig<
        NodeId = u64,
        Term = u64,
        Node = BasicNode,
        Membership = Membership<u64, BasicNode>,
    >,
{
    let width: u64 = 16;
    let t = C::now();
    let limit = t + Duration::from_secs(1);
    for peer in [2, 3] {
        for through in 0..=width {
            let ids = SharedIdGenerator::new();
            let epoch = |term| {
                let vote = Vote::<C::LeaderId>::new(term, 1).to_committed();
                let voters = Membership::new_with_defaults(vec![[1, 2, 3].into()], []);
                Leader::<C, _>::new(vote, voters, None, ids.clone())
            };
            let mut leader = epoch(4);
            let channel = leader.progress.try_get(&peer).unwrap().data.stream_id;
            assert!(leader.is_replication_stream_valid(&peer, channel));
            assert!(!leader.is_replication_stream_valid(&(5 - peer), channel));
            let mut q = PendingReadQueue::<C>::default();
            let mut pending = Vec::new();
            for i in 0..=width {
                let stamp = SendStamp::new(t, leader.heartbeat_round());
                pending.push(put(&mut q, stamp, limit, 9 + i));
                if i < width {
                    assert_eq!(leader.next_heartbeat_round(), i + 1);
                }
            }
            assert!(leader.last_quorum_acked_stamp().is_none());
            if through > 0 {
                leader.update_clock(&peer, SendStamp::new(t, through));
                let observed = leader.last_quorum_acked_stamp().unwrap();
                assert_eq!(observed, SendStamp::new(t, through));
                q.drain_satisfied(observed, Some(log_id::<C>(4, 1, 16)));
            }
            let mut blocked = Vec::new();
            for (i, mut rx) in (0..).zip(pending) {
                let result = take::<C>(&mut rx);
                if i < through {
                    let v = result.unwrap().unwrap();
                    assert_eq!(v.read_log_id().log_id().index(), 9 + i);
                    assert_eq!(v.is_ready_on_node(&1), 9 + i <= 16);
                } else {
                    assert!(result.is_none());
                    blocked.push(rx);
                }
            }
            // Re-election of the same node in this process has a different
            // replication stream. Across a process restart this generator
            // alone conveys no identity or authorization.
            q.drain_all_with_error(failed());
            for mut rx in blocked {
                assert!(take::<C>(&mut rx).unwrap().is_err());
            }
            let next = epoch(5);
            assert!(!next.is_replication_stream_valid(&peer, channel));
            assert!(next.last_quorum_acked_stamp().is_none());
            assert!(q.earliest_deadline().is_none());
        }
    }
    eprintln!("prefix check: both peers, 0..16 rounds, 17 waiters per cut, 578 outcomes");
}

pub fn run<C>()
where
    C: RaftTypeConfig<
        NodeId = u64,
        Term = u64,
        Node = BasicNode,
        Membership = Membership<u64, BasicNode>,
    >,
{
    // Fixed write quorum. Zero means no remote acknowledgement. Compare
    // every combination in both arrival orders, with a duplicate and with
    // a delayed lower stamp. No unverified wire data is used here.
    for b in 0..=2 {
        for c in 0..=2 {
            let mut result = None;
            for order in [[(2, b), (3, c)], [(3, c), (2, b)]] {
                let voters = Membership::new_with_defaults(vec![[1, 2, 3].into()], []);
                let vote = Vote::<C::LeaderId>::new(4, 1).to_committed();
                let mut leader = Leader::<C, _>::new(vote, voters, None, SharedIdGenerator::new());
                assert!(leader.last_quorum_acked_stamp().is_none());
                let when = C::now();
                assert_eq!(leader.next_heartbeat_round(), 1);
                assert_eq!(leader.next_heartbeat_round(), 2);
                for (id, round) in order {
                    if round > 0 {
                        for step in [round, round, 1] {
                            leader.update_clock(&id, SendStamp::new(when, step));
                        }
                    }
                }
                let observed = leader.last_quorum_acked_stamp();
                let choices = [0, 1].map(|r| observed.is_some_and(|s| s > SendStamp::new(when, r)));
                if let Some(prior) = result {
                    assert_eq!(choices, prior);
                }
                result = Some(choices);
            }
            let [one, two] = result.unwrap();
            println!("VoterFirst B{b}C{c} {one}");
            println!("VoterSecond B{b}C{c} {two}");
        }
    }
    let policy = LinearizerOption::from_read_policy(ReadPolicy::ReadIndex);
    assert_eq!(
        policy.effective_max_quorum_ack_age(Duration::from_secs(1)),
        Duration::ZERO
    );
    assert!(policy.heartbeat_if_quorum_ack_stale && !policy.relaxed);
    let t = C::now();
    let t1 = t + Duration::from_nanos(1);
    let deadline = t + Duration::from_secs(1);
    let stamp = SendStamp::new;
    let mut q = PendingReadQueue::<C>::default();

    // Emit the complete threshold table used in the model. Test an ordered
    // list of reads as well, since single-element queues cannot catch errors
    // in prefix removal or in the secondary deadline index.
    for (name, after) in [
        ("First", stamp(t, 0)),
        ("Same", stamp(t, 1)),
        ("Tick", stamp(t1, 1)),
    ] {
        for (event, seen) in [
            ("Prior", stamp(t, 0)),
            ("One", stamp(t, 1)),
            ("Two", stamp(t, 2)),
            ("Append", stamp(t1, 0)),
            ("Later", stamp(t1, 2)),
        ] {
            let mut rx = put(&mut q, after, deadline, 9);
            q.drain_satisfied(seen, Some(log_id::<C>(4, 1, 10)));
            let permit = take::<C>(&mut rx).is_some_and(|r| r.is_ok());
            println!("{name} {event} {permit}");
            q.drain_all_with_error(failed());
            assert!(q.earliest_deadline().is_none());
        }
    }
    let mut first = put(&mut q, stamp(t, 0), deadline, 9);
    let mut second = put(&mut q, stamp(t, 1), deadline, 10);
    let mut late = put(&mut q, stamp(t, 2), deadline, 11);
    q.drain_satisfied(stamp(t, 2), Some(log_id::<C>(4, 1, 9)));
    for (rx, index) in [(&mut first, 9), (&mut second, 10)] {
        let v = take::<C>(rx).expect("pending after fresh proof").unwrap();
        assert_eq!(v.read_log_id().log_id().index(), index);
        assert_eq!(v.applied().unwrap().index(), 9);
        assert_eq!(v.is_ready_on_node(&1), index == 9);
    }
    assert!(take::<C>(&mut late).is_none());
    q.drain_satisfied(stamp(t, 1), None);
    assert!(take::<C>(&mut late).is_none());
    q.drain_satisfied(stamp(t, 3), Some(log_id::<C>(4, 1, 11)));
    assert!(take::<C>(&mut late).unwrap().unwrap().is_ready_on_node(&1));
    assert!(q.earliest_deadline().is_none());

    let mut slow = put(&mut q, stamp(t, 0), deadline, 9);
    let mut early = put(&mut q, stamp(t, 1), t1, 10);
    assert_eq!(q.earliest_deadline(), Some(t1));
    q.drain_expired(t1, |_| failed());
    assert!(take::<C>(&mut early).unwrap().is_err());
    assert!(take::<C>(&mut slow).is_none());
    q.drain_all_with_error(failed());
    assert!(take::<C>(&mut slow).unwrap().is_err());
    assert!(q.earliest_deadline().is_none());

    // Dropping a caller cannot transfer its result or jam later readers.
    drop(put(&mut q, stamp(t, 0), deadline, 9));
    let mut other = put(&mut q, stamp(t, 1), deadline, 10);
    q.drain_satisfied(stamp(t, 2), Some(log_id::<C>(4, 1, 10)));
    assert_eq!(
        take::<C>(&mut other)
            .unwrap()
            .unwrap()
            .read_log_id()
            .log_id()
            .index(),
        10
    );
    assert!(q.earliest_deadline().is_none());
    prefix::<C>();
}
