// SPDX-License-Identifier: Apache-2.0
//! Directly drive the same proposals and serialized operations accepted by R3.
use super::*;

const A: &str = "WORK";
const B: &str = "AUDIT";

fn setup(limit: i64, count: u64) -> Replica {
    let mut r = Replica::catalog();
    r.apply(
        10,
        &Command::Create {
            name: "S".into(),
            config: json!({"name":"S","subjects":["items.*"],"storage":"file",
                       "num_replicas":3,"max_consumers":limit}),
        },
    )
    .unwrap();
    for i in 1..=count {
        r.apply(
            10,
            &Command::Publish {
                subject: "items.one".into(),
                headers: vec![],
                payload: i.to_be_bytes().into(),
            },
        )
        .unwrap();
    }
    r
}

fn op(name: &str, op: ConsumerOp) -> Command {
    Command::Consumer {
        stream: "S".into(),
        name: name.into(),
        op,
    }
}

fn config(name: &str) -> Value {
    json!({"durable_name":name,"num_replicas":3,"ack_policy":"explicit"})
}

fn add(r: &mut Replica, name: &str) {
    r.apply(10, &op(name, ConsumerOp::propose_create(config(name))))
        .expect("each durable must have its own delivery history");
}

fn pair(count: u64) -> Replica {
    let mut r = setup(-1, count);
    add(&mut r, A);
    add(&mut r, B);
    r
}

fn delete(name: &str) -> Command {
    op(
        name,
        serde_json::from_value(json!("Delete")).expect("delete must be ordered by Raft"),
    )
}

fn pull(r: &mut Replica, name: &str, now: u64) -> String {
    r.apply(now, &op(name, ConsumerOp::Pull)).unwrap()["reply"]
        .as_str()
        .unwrap()
        .into()
}

fn ack(name: &str, token: &str) -> Command {
    op(
        name,
        ConsumerOp::Ack {
            token: token.into(),
        },
    )
}

fn pos(r: &mut Replica, name: &str) -> [u64; 6] {
    let v = r.apply(10, &op(name, ConsumerOp::Info)).unwrap();
    [
        v["delivered"]["consumer_seq"].as_u64().unwrap(),
        v["delivered"]["stream_seq"].as_u64().unwrap(),
        v["ack_floor"]["consumer_seq"].as_u64().unwrap(),
        v["ack_floor"]["stream_seq"].as_u64().unwrap(),
        v["num_ack_pending"].as_u64().unwrap(),
        v["num_pending"].as_u64().unwrap(),
    ]
}

fn restore(r: &Replica) -> Replica {
    let bytes = r.checkpoint().unwrap();
    let recovered = Replica::restore(&bytes).unwrap();
    assert_eq!(recovered.checkpoint().unwrap(), bytes);
    recovered
}

#[test]
fn metadata_matches_ordered_info_without_changing_clock_deadlines_or_ack_holes() {
    let mut r = pair(5);
    let first = pull(&mut r, A, 20);
    let second = pull(&mut r, A, 21);
    r.apply(22, &ack(A, &second)).unwrap();
    let audit = pull(&mut r, B, 23);
    r.apply(24, &ack(B, &audit)).unwrap();
    let before = r.checkpoint().unwrap();
    for now in [0, 24, 100_000_000_000] {
        for (stream, reader) in [
            ("S", None),
            ("S", Some(A)),
            ("S", Some(B)),
            ("S", Some("MISSING")),
            ("UNRELATED", Some(B)),
            ("UNRELATED", None),
        ] {
            let command = match reader {
                None => Command::Info {
                    name: stream.into(),
                },
                Some(name) => Command::Consumer {
                    stream: stream.into(),
                    name: name.into(),
                    op: ConsumerOp::Info,
                },
            };
            let expected = r.clone().apply(now, &command);
            assert_eq!(r.catalog_info(stream, reader, now), expected);
            assert_eq!(r.checkpoint().unwrap(), before);
        }
    }
    let mut disk = restore(&r);
    assert_eq!(
        disk.catalog_info("S", Some(A), 24).unwrap()["ack_floor"]["stream_seq"],
        0
    );
    disk.apply(25, &ack(A, &first)).unwrap();
    assert_eq!(
        disk.catalog_info("S", Some(A), 25).unwrap()["ack_floor"]["stream_seq"],
        2
    );
    assert_eq!(
        disk.catalog_info("S", Some(B), 25).unwrap()["ack_floor"]["stream_seq"],
        1
    );
    assert_eq!(disk.clock, 25);
}

#[test]
fn metadata_does_not_age_duplicate_ids_on_a_leader_with_a_faster_clock() {
    let mut r = pair(0);
    let publish = Command::Publish {
        subject: "items.one".into(),
        headers: b"NATS/1.0\r\nNats-Msg-Id: first\r\n\r\n".to_vec(),
        payload: b"value".to_vec(),
    };
    let sent = 100;
    assert_eq!(r.apply(sent, &publish).unwrap()["seq"], 1);
    let boundary = sent + 120_000_000_000;
    let before = r.checkpoint().unwrap();
    for reader in [None, Some(A), Some(B)] {
        r.catalog_info("S", reader, boundary).unwrap();
    }
    assert_eq!(r.checkpoint().unwrap(), before);
    let mut next = restore(&r);
    let inside = next.apply(boundary - 1, &publish).unwrap();
    assert_eq!(inside["duplicate"], true);
    assert_eq!(inside["seq"], 1);
    assert_eq!(next.apply(boundary, &publish).unwrap()["seq"], 2);

    // On replay the old, committed INFO really did advance the clock.
    r.apply(boundary, &op(A, ConsumerOp::Info)).unwrap();
    assert_eq!(restore(&r).apply(boundary - 1, &publish).unwrap()["seq"], 2);
}

#[test]
fn metadata_does_not_resurrect_a_removed_reader_or_change_historical_replay() {
    let mut r = pair(2);
    let initial = r.catalog_info("S", Some(A), 10).unwrap();
    r.apply(30, &delete(A)).unwrap();
    assert_eq!(
        r.catalog_info("S", Some(A), 31).unwrap_err()["err_code"],
        10014
    );
    add(&mut r, A);
    let recreated = r.catalog_info("S", Some(A), 40).unwrap();
    assert_ne!(initial["created"], recreated["created"]);
    assert_eq!(r.clock, 31);
    let old_entry = op(A, ConsumerOp::Info);
    assert_eq!(r.apply(40, &old_entry).unwrap(), recreated);
    assert_eq!(restore(&r).clock, 40);
    r.apply(41, &Command::Delete { name: "S".into() }).unwrap();
    assert_eq!(
        r.catalog_info("S", None, 42).unwrap_err()["err_code"],
        10059
    );
    assert!(Replica::default().catalog_info("S", None, 42).is_err());
}

fn rejected(r: &mut Replica, cmd: &Command, code: u64) {
    let before = r.checkpoint().unwrap();
    assert_eq!(r.apply(10, cmd).unwrap_err()["err_code"], code);
    assert_eq!(r.checkpoint().unwrap(), before);
}

#[test]
fn two_cursors_keep_independent_pending_messages_and_ack_holes() {
    let mut r = pair(5);
    let mut saved = vec![];
    for seq in 1..=5 {
        let a = pull(&mut r, A, 10);
        if seq != 2 {
            r.apply(10, &ack(A, &a)).unwrap();
        }
        if seq <= 3 {
            let b = pull(&mut r, B, 10);
            rejected(&mut r, &ack(B, &a), 10003);
            rejected(&mut r, &ack(A, &b), 10003);
            if seq != 1 {
                r.apply(10, &ack(B, &b)).unwrap();
            }
            saved.push((a, b));
        }
        r = restore(&r);
    }
    assert_eq!(pos(&mut r, A), [5, 5, 1, 1, 1, 0]);
    assert_eq!(pos(&mut r, B), [3, 3, 0, 0, 1, 2]);
    for _ in 0..2 {
        r.apply(10, &ack(A, &saved[1].0)).unwrap();
        r = restore(&r);
        assert_eq!(pos(&mut r, A), [5, 5, 5, 5, 0, 0]);
        assert_eq!(pos(&mut r, B), [3, 3, 0, 0, 1, 2]);
    }
    r.apply(10, &ack(B, &saved[0].1)).unwrap();
    assert_eq!(pos(&mut r, B), [3, 3, 3, 3, 0, 2]);
    assert_eq!(pull(&mut r, B, 10), "$JS.ACK.S.AUDIT.1.4.4.10.1");
}

#[test]
fn replay_preserves_both_historical_limits_and_the_new_admission_rule() {
    let mut r = setup(-1, 1);
    add(&mut r, A);
    for scope in [None, Some("stream")] {
        let mut old = json!({"Create":{"config":config(B)}});
        if let Some(scope) = scope {
            old["Create"]["scope"] = scope.into();
        }
        let saved: ConsumerOp = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(&saved).unwrap(), old);
        rejected(&mut r, &op(B, saved), 10026);
    }
    let proposed = ConsumerOp::propose_create(config(B));
    let v = serde_json::to_value(&proposed).unwrap();
    assert_eq!(
        v["Create"]["scope"], "durable",
        "new proposal must be distinguishable from a rejected historical create"
    );
    let cmd = op(B, serde_json::from_value(v).unwrap());
    r.apply(10, &cmd).unwrap();
    r = restore(&r);
    let before = r.checkpoint().unwrap();
    r.apply(10, &cmd).unwrap();
    assert_eq!(r.checkpoint().unwrap(), before);
    rejected(
        &mut r,
        &op("THIRD", ConsumerOp::propose_create(config("THIRD"))),
        10026,
    );
    let mut change = config(A);
    change["ack_wait"] = json!(5_000_000_000u64);
    rejected(&mut r, &op(A, ConsumerOp::propose_create(change)), 10148);
    let mut limited = setup(1, 0);
    add(&mut limited, A);
    rejected(&mut limited, &cmd, 10026);
    restore(&limited);
}

#[test]
fn late_acks_cannot_settle_a_recreated_consumer_even_on_the_same_record() {
    let mut r = setup(-1, 1);
    add(&mut r, A);
    let original = pull(&mut r, A, 10);
    assert_eq!(original, "$JS.ACK.S.WORK.1.1.1.10.0");
    let mut stale = vec![original];
    for n in 1..=3 {
        assert_eq!(r.apply(1, &delete(A)).unwrap(), json!({"success":true}));
        r = restore(&r);
        rejected(&mut r, &delete(A), 10014);
        rejected(&mut r, &op(A, ConsumerOp::Info), 10014);
        add(&mut r, A);
        let new = pull(&mut r, A, 1);
        assert_eq!(
            new,
            format!("$JS.ACK._.szMpdrwD.S.WORK.1.1.1.10.0.{}", 10 + n)
        );
        r = restore(&r);
        for old in &stale {
            rejected(&mut r, &ack(A, old), 10003);
        }
        for bad in [
            new.replace(".szMpdrwD.", ".other."),
            new.replace(".10.0.", ".10.1."),
            new.replace(".WORK.", ".OTHER."),
            format!("{new}.x"),
        ] {
            rejected(&mut r, &ack(A, &bad), 10003);
        }
        assert_eq!(pos(&mut r, A), [1, 1, 0, 0, 1, 0]);
        r.apply(10, &ack(A, &new)).unwrap();
        r = restore(&r);
        r.apply(10, &ack(A, &new)).unwrap();
        assert_eq!(pos(&mut r, A), [1, 1, 1, 1, 0, 0]);
        stale.push(new);
    }
}

#[test]
fn deletion_and_recreation_do_not_invalidate_another_pending_ack_or_waiter() {
    let mut r = pair(1);
    let survivor = pull(&mut r, B, 10);
    let old = pull(&mut r, A, 10);
    let waiting = |name| op(name, ConsumerOp::ResumePull { created: 10 });
    for name in [A, B] {
        assert_eq!(
            r.apply(10, &op(name, ConsumerOp::Pull)).unwrap_err()["created"],
            10
        );
    }
    r.apply(10, &delete(A)).unwrap();
    add(&mut r, A);
    r = restore(&r);
    rejected(&mut r, &waiting(A), 10014);
    rejected(&mut r, &ack(A, &old), 10003);
    assert_eq!(pos(&mut r, A), [0, 0, 0, 0, 0, 1]);
    r.apply(10, &ack(B, &survivor)).unwrap();
    assert_eq!(pos(&mut r, B), [1, 1, 1, 1, 0, 0]);
    r.apply(
        10,
        &Command::Publish {
            subject: "items.next".into(),
            headers: vec![],
            payload: vec![2],
        },
    )
    .unwrap();
    let second = r.apply(10, &waiting(B)).unwrap();
    assert_eq!(second["reply"], "$JS.ACK.S.AUDIT.1.2.2.11.0");
    assert_eq!(pos(&mut r, A), [0, 0, 0, 0, 0, 2]);
    r.apply(10, &delete(B)).unwrap();
    let a = pull(&mut r, A, 10);
    r = restore(&r);
    r.apply(10, &ack(A, &a)).unwrap();
    assert_eq!(pos(&mut r, A), [1, 1, 1, 1, 0, 1]);
    r.apply(10, &Command::Delete { name: "S".into() }).unwrap();
    let empty: Value = serde_json::from_slice(&restore(&r).checkpoint().unwrap()).unwrap();
    assert_eq!(empty["version"], 2);
    assert!(empty.get("history").is_none());
}

#[test]
fn concurrent_deadlines_do_not_merge_attempts_for_the_same_record() {
    let mut r = pair(1);
    let a = pull(&mut r, A, 10);
    let b = pull(&mut r, B, 20);
    let due = 30_000_000_010;
    let again = pull(&mut r, A, due);
    assert_ne!(a, again);
    assert_eq!(
        r.apply(due, &op(B, ConsumerOp::Pull)).unwrap_err()["retry_ns"],
        10
    );
    r = restore(&r);
    rejected(&mut r, &ack(B, &again), 10003);
    r.apply(due, &ack(A, &a)).unwrap();
    assert_eq!(pos(&mut r, A), [2, 1, 2, 1, 0, 0]);
    assert_eq!(pos(&mut r, B), [1, 1, 0, 0, 1, 0]);
    let later = pull(&mut r, B, due + 10);
    r.apply(due + 10, &ack(B, &later)).unwrap();
    r.apply(due + 10, &ack(B, &b)).unwrap();
    assert_eq!(pos(&mut restore(&r), B), [2, 1, 2, 1, 0, 0]);
}

#[test]
fn v6_snapshot_rejects_ambiguous_histories_and_retirement_boundaries() {
    let mut r = pair(2);
    let a = pull(&mut r, A, 10);
    r.apply(10, &ack(A, &a)).unwrap();
    pull(&mut r, B, 10);
    let bad = |r: &Replica, edits: &[(&str, Value)]| {
        let v: Value = serde_json::from_slice(&r.checkpoint().unwrap()).unwrap();
        assert_eq!(v["version"], 6);
        for (p, replacement) in edits {
            let mut corrupt = v.clone();
            *corrupt.pointer_mut(p).unwrap() = replacement.clone();
            assert!(
                Replica::restore(&serde_json::to_vec(&corrupt).unwrap()).is_err(),
                "{p}"
            );
        }
    };
    let v: Value = serde_json::from_slice(&restore(&r).checkpoint().unwrap()).unwrap();
    let entries = v["history"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(
        [&entries[0]["name"], &entries[1]["name"]],
        [&json!(B), &json!(A)]
    );
    bad(
        &r,
        &[
            ("/version", json!(5)),
            ("/history", json!(entries)),
            ("/history/entries", json!([entries[1], entries[0]])),
            ("/history/entries", json!([entries[0]])),
            ("/history/entries/0/name", json!(A)),
            ("/history/entries/1/stream", json!("OTHER")),
            ("/history/entries/0/issued/0/settled", json!(10)),
            ("/history/entries/1/issued/0/settled", Value::Null),
            ("/state/streams/S/config/max_consumers", json!(1)),
            ("/state/streams/S/consumers/AUDIT/pending", json!({})),
            ("/state/streams/S/consumers/WORK/floor", json!(0)),
        ],
    );
    r.apply(10, &delete(A)).unwrap();
    bad(
        &r,
        &[
            ("/history/retired", json!([])),
            ("/history/retired", json!([["S", 10], ["S", 10]])),
            ("/history/retired/0/0", json!("OTHER")),
            ("/history/retired/0/1", json!(9)),
            ("/history/retired/0/1", json!(11)),
            ("/history/entries", json!(entries)),
        ],
    );
    r.apply(10, &delete(B)).unwrap();
    let mut r = restore(&r);
    add(&mut r, B);
    assert_eq!(
        pull(&mut r, B, 10),
        "$JS.ACK._.szMpdrwD.S.AUDIT.1.1.1.10.1.12"
    );
}

#[test]
fn settling_one_consumer_does_not_evict_the_other_at_the_retry_limit() {
    let mut r = pair(1);
    let first = pull(&mut r, A, 10);
    for i in 1..=4096 {
        pull(&mut r, A, 10 + i * 30_000_000_000);
    }
    let mut r = restore(&r);
    let now = 10 + 4097 * 30_000_000_000;
    assert_eq!(
        r.apply(now, &op(A, ConsumerOp::Pull)).unwrap_err()["err_code"],
        10008
    );
    let other = pull(&mut r, B, now);
    r.apply(now, &ack(B, &other)).unwrap();
    r = restore(&r);
    assert_eq!(pos(&mut r, A), [4097, 1, 0, 0, 1, 0]);
    assert_eq!(pos(&mut r, B), [1, 1, 1, 1, 0, 0]);
    r.apply(now, &ack(A, &first)).unwrap();
    assert_eq!(pos(&mut restore(&r), A), [4097, 1, 4097, 1, 0, 0]);
}

#[test]
fn all_720_paired_ack_orders_match_independent_floors_after_each_restart() {
    // Follow every ordering of six receipts. WORK uses a recreated identity,
    // AUDIT retains its original ACKs, both consume the very same records.
    fn walk(r: &Replica, tokens: &[Command], settled: u8) -> usize {
        if settled == 0b111111 {
            return 1;
        }
        let mut paths = 0;
        for (i, cmd) in tokens.iter().enumerate() {
            if settled & (1 << i) != 0 {
                continue;
            }
            let mut next = r.clone();
            next.apply(10, cmd).unwrap();
            let mut next = restore(&next);
            let before = next.checkpoint().unwrap();
            next.apply(10, cmd).unwrap();
            assert_eq!(next.checkpoint().unwrap(), before);
            let seen = settled | (1 << i);
            for (n, name) in [A, B].iter().enumerate() {
                let bits = (seen >> (n * 3)) & 7;
                let floor = u64::from(bits.trailing_ones());
                let pending = 3 - u64::from(bits.count_ones());
                assert_eq!(pos(&mut next, name), [3, 3, floor, floor, pending, 0]);
            }
            paths += walk(&next, tokens, seen);
        }
        paths
    }
    let mut r = pair(3);
    r.apply(10, &delete(A)).unwrap();
    add(&mut r, A);
    let mut tokens = vec![];
    for name in [A, B] {
        for _ in 1..=3 {
            tokens.push(ack(name, &pull(&mut r, name, 10)));
        }
    }
    assert_eq!(walk(&restore(&r), &tokens, 0), 720);
}

#[test]
fn v6_requires_the_exact_generation_and_a_checked_deletion_clock() {
    let mut r = pair(1);
    r.apply(10, &delete(A)).unwrap();
    add(&mut r, A);
    let issued = pull(&mut r, A, 11);
    let v: Value = serde_json::from_slice(&r.checkpoint().unwrap()).unwrap();
    assert_eq!(v["history"]["entries"][1]["generation"], 11);
    for (p, replacement) in [
        ("/history/retired", json!([])),
        ("/history/entries/1/generation", json!(10)),
        ("/history/entries/1/generation", Value::Null),
        ("/history/entries/0", {
            let mut h = v["history"]["entries"][0].clone();
            h["generation"] = json!(10);
            h
        }),
    ] {
        let mut invalid = v.clone();
        *invalid.pointer_mut(p).unwrap() = replacement;
        assert!(
            Replica::restore(&serde_json::to_vec(&invalid).unwrap()).is_err(),
            "{p}"
        );
    }
    r.apply(11, &ack(A, &issued)).unwrap();
    r.apply(u64::MAX, &op(A, ConsumerOp::Info)).unwrap();
    let before = r.checkpoint().unwrap();
    assert!(r.apply(0, &delete(A)).is_err());
    assert_eq!(restore(&r).checkpoint().unwrap(), before);
}
