// SPDX-License-Identifier: Apache-2.0
use super::*;

fn consumer(threshold: u64) -> (Stream, Consumer) {
    let cfg = config::stream(
        "INACTIVITY",
        &json!({"name":"INACTIVITY","subjects":["events"],"storage":"file"}),
    )
    .unwrap();
    let s = Stream::new(cfg, 1);
    let cfg = config::consumer(
        "WORKER",
        &json!({"durable_name":"WORKER","ack_policy":"explicit","inactive_threshold":threshold}),
    )
    .unwrap();
    let mut c = Consumer::new(cfg, &s, 1_000);
    c.pull_idle_jitter = 0;
    (s, c)
}

#[test]
fn latest_finite_processing_deadline_and_ack_activity_extend_idle_grace() {
    let (_, mut c) = consumer(100);
    c.delivery = 2;
    c.cursor = 2;
    for (seq, deadline) in [(1, 1_300), (2, 1_800)] {
        c.pending.insert(
            seq,
            Pending {
                first_delivery: seq,
                deliveries: 1,
                deadline,
            },
        );
    }
    assert!(!c.expired(1_100));
    assert!(!c.expired(1_899));
    assert!(c.expired(1_900));
    // An ACK removes the later window and is itself ordinary activity.
    assert!(c.ack(2, b"+ACK", 1_470));
    assert!(!c.expired(1_569));
    assert!(c.expired(1_570));
}

#[test]
fn a_waiting_pull_protects_its_consumer_and_timeout_uses_actual_deadline() {
    let (s, mut c) = consumer(100);
    let req = Pull::parse("reply", br#"{"batch":1,"expires":1000}"#, &c.config, 1_000).unwrap();
    c.enqueue(req, 1_000).unwrap();
    assert!(!c.expired(1_999));
    let out = c.pump("INACTIVITY", &s.messages, 2_020);
    assert_eq!(out.len(), 1);
    assert!(out[0].headers.starts_with(b"NATS/1.0 408 Request Timeout"));
    assert!(c.waiting.is_empty());
    assert!(!c.expired(2_099));
    assert!(c.expired(2_100));
}
