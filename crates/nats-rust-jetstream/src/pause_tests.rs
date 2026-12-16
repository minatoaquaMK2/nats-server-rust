// SPDX-License-Identifier: Apache-2.0
//! Direct entry point tests (engine still handles real API subject strings).
use crate::{now, timestamp, Engine, Message};
use serde_json::{json, Value};

const PAUSE: &str = "$JS.API.CONSUMER.PAUSE.DEVICE.C";
const INFO: &str = "$JS.API.CONSUMER.INFO.DEVICE.C";
const NEXT: &str = "$JS.API.CONSUMER.MSG.NEXT.DEVICE.C";
const EVENT: &str = "$JS.EVENT.ADVISORY.CONSUMER.PAUSE.DEVICE.C";

fn request(engine: &mut Engine, path: &str, input: Value) -> Vec<Message> {
    let wire = serde_json::to_vec(&input).unwrap();
    let result = engine.publish(path, Some("inbox"), &[], &wire);
    assert!(result.handled);
    result.messages
}

fn json_body(reply: &Message) -> Value {
    serde_json::from_slice(&reply.payload).unwrap()
}

fn setup() -> (tempfile::TempDir, Engine) {
    let store = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(store.path()).unwrap();
    let made = request(
        &mut engine,
        "$JS.API.STREAM.CREATE.DEVICE",
        json!({"name":"DEVICE","subjects":["sensor.report"],"storage":"file"}),
    );
    assert_eq!(json_body(&made[0])["did_create"], true);
    assert_eq!(json_body(&create(&mut engine, json!({}))[0])["name"], "C");
    assert!(engine.publish("sensor.report", None, &[], b"okay").handled);
    (store, engine)
}

fn create(engine: &mut Engine, options: Value) -> Vec<Message> {
    let mut config = json!({"durable_name":"C","ack_policy":"explicit"});
    config
        .as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    request(
        engine,
        "$JS.API.CONSUMER.CREATE.DEVICE.C",
        json!({"stream_name":"DEVICE","config":config}),
    )
}

#[test]
fn pause_restart_then_deadline_releases_one_waiting_delivery() {
    let (store, mut engine) = setup();
    let deadline = now() + 30_000_000_000;
    let stamp = timestamp(deadline);
    let result = request(&mut engine, PAUSE, json!({"pause_until":stamp}));
    assert_eq!(json_body(&result[0])["paused"], true);
    assert_eq!(result[1].subject, EVENT);
    drop(engine);

    let mut engine = Engine::open(store.path()).unwrap();
    let info = request(&mut engine, INFO, json!({}));
    assert_eq!(json_body(&info[0])["config"]["pause_until"], stamp);
    assert!(request(
        &mut engine,
        NEXT,
        json!({"batch":1,"expires":60_000_000_000_i64})
    )
    .is_empty());
    assert!(engine.tick_at(deadline - 1).is_empty());
    let ready = engine.tick_at(deadline);
    let expiry = ready.iter().find(|m| m.subject == EVENT).unwrap();
    assert_eq!(json_body(expiry)["paused"], false);
    let data: Vec<_> = ready
        .iter()
        .filter(|m| m.original_subject.as_deref() == Some("sensor.report"))
        .collect();
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].payload, b"okay");
    assert!(engine.tick_at(deadline + 1).is_empty());
}

#[test]
fn ordinary_update_keeps_pause_and_cancelled_pull_keeps_sequence() {
    let (_store, mut engine) = setup();
    let stamp = timestamp(now() + 30_000_000_000);
    assert_eq!(
        json_body(&request(&mut engine, PAUSE, json!({"pause_until":stamp}))[0])["paused"],
        true
    );
    let update = create(
        &mut engine,
        json!({"description":"changed","pause_until":"1970-01-01T00:00:00Z"}),
    );
    assert_eq!(json_body(&update[0])["config"]["pause_until"], stamp);
    assert!(request(&mut engine, NEXT, json!({"batch":1})).is_empty());
    engine.update_interest(|_| false);
    let resumed = request(&mut engine, PAUSE, json!({}));
    assert_eq!(json_body(&resumed[0])["paused"], false);
    assert!(resumed.iter().all(|m| m.original_subject.is_none()));
    let next = request(&mut engine, NEXT, json!({"batch":1}));
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].payload, b"okay");
    let last = request(&mut engine, INFO, json!({}));
    assert_eq!(json_body(&last[0])["delivered"]["stream_seq"], 1);
}

#[test]
fn paused_data_does_not_prevent_no_wait_status_or_ack() {
    let (_store, mut engine) = setup();
    let next = request(&mut engine, NEXT, json!({"batch":1}));
    let ack = next[0].reply.as_deref().unwrap();
    let stamp = timestamp(now() + 30_000_000_000);
    request(&mut engine, PAUSE, json!({"pause_until":stamp}));
    let outcome = engine.publish(ack, Some("inbox"), &[], b"+ACK");
    assert!(outcome.handled);
    assert_eq!(outcome.messages.len(), 1);
    assert!(engine.publish("sensor.report", None, &[], b"next").handled);
    let no_wait = request(&mut engine, NEXT, json!({"batch":1,"no_wait":true}));
    assert_eq!(no_wait.len(), 1);
    assert_eq!(no_wait[0].headers, b"NATS/1.0 404 No Messages\r\n\r\n");
    let ci = json_body(&request(&mut engine, INFO, json!({}))[0]);
    assert_eq!(ci["ack_floor"]["stream_seq"], 1);
    assert_eq!(ci["num_pending"], 1);
}
