// SPDX-License-Identifier: Apache-2.0
use super::*;

fn stream() -> Stream {
    let cfg = config::stream(
        "EVENTS",
        &json!({"name":"EVENTS", "subjects":["events"], "storage":"file"}),
    )
    .unwrap();
    let mut s = Stream::new(cfg, 1);
    s.append("events", &[], b"first", 100).unwrap();
    s.append("events", &[], b"second", 120).unwrap();
    s
}

fn cfg(schedule: &[u64], cap: i64) -> Value {
    config::consumer(
        "READER",
        &json!({
            "durable_name":"READER", "ack_policy":"explicit",
            "backoff":schedule, "max_deliver":cap
        }),
    )
    .unwrap()
}

#[test]
fn portable_backoff_encodes_per_message_attempt_base_and_restores_deadline() {
    let s = stream();
    let mut c = Consumer::new(cfg(&[10, 60, 100], 8), &s, 130);
    c.delivery = 6;
    c.cursor = 2;
    c.pending.extend([
        (
            1,
            Pending {
                first_delivery: 1,
                deliveries: 5,
                deadline: 500,
            },
        ),
        (
            2,
            Pending {
                first_delivery: 3,
                deliveries: 1,
                deadline: 230,
            },
        ),
    ]);
    let saved = c.go_state(&s).unwrap();
    assert_eq!(saved.pending[&1].timestamp, 400);
    assert_eq!(saved.pending[&2].timestamp, 220);
    assert_eq!(saved.redelivered, BTreeMap::from([(1, 4)]));
    // Much later import: these are already due, not fresh timers.
    let mut recovered = Consumer::from_go_state(c.config.clone(), saved, &s, 50_000).unwrap();
    assert_eq!(recovered.config, c.config);
    assert_eq!(recovered.pending, c.pending);
    assert_eq!(recovered.delivery, c.delivery);
    assert_eq!(recovered.cursor, c.cursor);
    assert!(!recovered.ready(&s.messages, 50_000));
    let request = Pull::parse("reply", b"", &recovered.config, 50_000).unwrap();
    recovered.enqueue(request, 50_000).unwrap();
    assert!(recovered.ready(&s.messages, 50_000));
    let out = recovered.pump("EVENTS", &s.messages, 50_000);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].payload, b"first");
    assert_eq!(recovered.pending[&1].deadline, 50_100);
    assert_eq!(recovered.go_state(&s).unwrap().redelivered[&1], 5);
}

#[test]
fn portable_backoff_keeps_unsupported_schedule_profiles_native() {
    let s = stream();
    assert!(Consumer::new(cfg(&[10, 60], -1), &s, 130)
        .go_state(&s)
        .is_some());
    for schedule in [&[0, 60][..], &[10, 0], &[0]] {
        assert!(Consumer::new(cfg(schedule, 8), &s, 130)
            .go_state(&s)
            .is_none());
    }
    let mut advanced = cfg(&[10, 60], 4);
    advanced["replay_policy"] = json!("original");
    assert!(Consumer::new(advanced, &s, 130).go_state(&s).is_none());
    // A change for scheduled consumers does not silently widen the established
    // plain-AckWait portable profile for finite limits.
    assert!(Consumer::new(cfg(&[], 4), &s, 130).go_state(&s).is_none());
}

#[test]
fn portable_original_replay_starts_at_restored_cursor_without_old_pull_clock() {
    let cfg = config::stream(
        "REPLAY",
        &json!({"name":"REPLAY","subjects":["events"],"storage":"file"}),
    )
    .unwrap();
    let mut s = Stream::new(cfg, 1);
    s.append("events", &[], b"first", 100_000_000).unwrap();
    s.append("events", &[], b"second", 450_000_000).unwrap();
    s.append("events", &[], b"third", 750_000_000).unwrap();
    let config = config::consumer(
        "READER",
        &json!({"durable_name":"READER","ack_policy":"explicit","replay_policy":"original"}),
    )
    .unwrap();
    let mut src = Consumer::new(config.clone(), &s, 900_000_000);
    let at = 1_000_000_000;
    let wait = Pull::parse("source.inbox", br#"{"batch":2}"#, &src.config, at).unwrap();
    src.enqueue(wait, at).unwrap();
    assert_eq!(src.pump("REPLAY", &s.messages, at)[0].payload, b"first");
    assert!(src.ack(1, b"+ACK", at));
    assert_eq!(src.replay_wakeup(at), Some(at + 350_000_000));
    assert_eq!(src.waiting.len(), 1);
    let archived = src.go_state(&s).unwrap();
    assert_eq!(
        (archived.delivered.stream, archived.ack_floor.stream),
        (1, 1)
    );

    let at = 5_000_000_000;
    let mut restored = Consumer::from_go_state(config, archived, &s, at).unwrap();
    assert!(restored.waiting.is_empty() && restored.replay.selected.is_none());
    assert_eq!(restored.replay.boundary, Some(3));
    let wait = Pull::parse("dest.inbox", br#"{"batch":2}"#, &restored.config, at).unwrap();
    restored.enqueue(wait, at).unwrap();
    let result = restored.pump("REPLAY", &s.messages, at);
    assert_eq!(result.len(), 1);
    assert_eq!(
        (result[0].subject.as_str(), result[0].payload.as_slice()),
        ("dest.inbox", &b"second"[..])
    );
    let next = at + 300_000_000;
    assert_eq!(restored.replay_wakeup(at), Some(next));
    assert!(!restored.ready(&s.messages, next - 1));
    assert_eq!(
        restored.pump("REPLAY", &s.messages, next)[0].payload,
        b"third"
    );
    let backed_up = restored.go_state(&s).unwrap();
    let restored_again =
        Consumer::from_go_state(restored.config.clone(), backed_up, &s, at).unwrap();
    assert_eq!(restored_again.cursor, 3);
    assert!(restored_again.replay.boundary.is_none());
}
