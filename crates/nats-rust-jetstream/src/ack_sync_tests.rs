// SPDX-License-Identifier: Apache-2.0
use crate::{Engine, Message, Outcome, Value};
use serde_json::json;

fn call(e: &mut Engine, subject: &str, value: Value) -> Outcome {
    let out = e.publish(
        subject,
        Some("API.REPLY"),
        &[],
        &serde_json::to_vec(&value).unwrap(),
    );
    assert!(out.handled);
    out
}

#[test]
fn prior_delivery_ack_reply_does_not_mutate_durable_state() {
    let root = tempfile::tempdir().unwrap();
    let mut e = Engine::open(root.path()).unwrap();
    call(
        &mut e,
        "$JS.API.STREAM.CREATE.MEASURE",
        json!({"name":"MEASURE","subjects":["reading"],"storage":"file"}),
    );
    call(
        &mut e,
        "$JS.API.CONSUMER.CREATE.MEASURE.TEAM",
        json!({"stream_name":"MEASURE","config":{"durable_name":"TEAM","ack_policy":"all"}}),
    );
    for payload in [b"one".as_slice(), b"two".as_slice()] {
        assert!(
            e.publish("reading", Some("API.REPLY"), &[], payload)
                .handled
        );
    }
    let messages = call(
        &mut e,
        "$JS.API.CONSUMER.MSG.NEXT.MEASURE.TEAM",
        json!({"batch":2}),
    )
    .messages;
    assert_eq!(messages.len(), 2);
    let old = messages[0].reply.as_deref().unwrap().to_owned();
    let newest = messages[1].reply.as_deref().unwrap();
    let ack = e.publish(newest, Some("ACK.REPLY"), &[], b"+ACK");
    assert_eq!(
        ack.messages,
        vec![Message {
            subject: "ACK.REPLY".into(),
            ..Default::default()
        }]
    );
    let after = e.state.clone();
    let replay = e.publish(&old, Some("ACK.REPLY"), &[], b"+ACK");
    assert_eq!(replay, ack);
    assert_eq!(e.state, after);
    drop(e);
    let mut e = Engine::open(root.path()).unwrap();
    let restored = e.state.clone();
    assert_eq!(e.publish(&old, Some("ACK.REPLY"), &[], b"+ACK"), ack);
    assert_eq!(e.state, restored);
}
