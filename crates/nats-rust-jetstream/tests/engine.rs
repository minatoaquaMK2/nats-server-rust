// SPDX-License-Identifier: Apache-2.0
//! Broker-independent regression tests. All stores are disposable and isolated.
use nats_rust_jetstream::{Engine, Message};
use serde_json::{json, Value};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
const NEXT: &str = "$JS.API.CONSUMER.MSG.NEXT.ORDERS.WORKER";
const REPLY: Option<&str> = Some("_INBOX.test");
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static INDEX: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "rust-js-{}-{}",
            std::process::id(),
            INDEX.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn open(&self) -> Engine {
        Engine::open(&self.0).unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn one(js: &mut Engine, subject: &str, h: &[u8], data: &[u8]) -> Message {
    let mut o = js.publish(subject, REPLY, h, data);
    assert!(o.handled, "{subject} not handled");
    assert_eq!(o.messages.len(), 1, "{subject}: {:?}", o.messages);
    o.messages.pop().unwrap()
}
fn json_msg(m: Message) -> Value {
    serde_json::from_slice(&m.payload).unwrap()
}
fn api(js: &mut Engine, subject: &str, data: Value) -> Value {
    json_msg(one(
        js,
        &format!("$JS.API.{subject}"),
        &[],
        &serde_json::to_vec(&data).unwrap(),
    ))
}
fn create(js: &mut Engine, store: &str) {
    let response = api(
        js,
        "STREAM.CREATE.ORDERS",
        json!({"name":"ORDERS","subjects":["orders.>"],"storage":store}),
    );
    assert_eq!(response["did_create"], true, "{response}");
}
fn durable(js: &mut Engine, opts: Value) {
    let mut cfg = json!({"durable_name":"WORKER","ack_policy":"explicit"});
    cfg.as_object_mut()
        .unwrap()
        .extend(opts.as_object().unwrap().clone());
    let r = api(
        js,
        "CONSUMER.DURABLE.CREATE.ORDERS.WORKER",
        json!({"stream_name":"ORDERS","config":cfg}),
    );
    assert_eq!(r["name"], "WORKER", "{r}");
}
fn next(js: &mut Engine) -> Message {
    one(js, NEXT, &[], br#"{"batch":1,"no_wait":true}"#)
}
fn ack(js: &mut Engine, m: Message, data: &[u8]) {
    let result = one(js, &m.reply.unwrap(), &[], data);
    assert_eq!(
        result,
        Message {
            subject: "_INBOX.test".into(),
            ..Message::default()
        }
    );
}
#[test]
fn restart_preserves_binary_data_monotonic_sequence_dedup_and_durable_ack() {
    let temp = Temp::new();
    let id = b"NATS/1.0\r\nNats-Msg-Id: abc\r\n\r\n";
    {
        let mut js = temp.open();
        assert!(Engine::open(&temp.0).is_err(), "exclusive store lock");
        create(&mut js, "file");
        assert_eq!(
            json_msg(one(&mut js, "orders.new", &[], b"one")),
            json!({"stream":"ORDERS","seq":1})
        );
        assert_eq!(
            json_msg(one(&mut js, "orders.new", id, b"\x00\xff\r\ntwo"))["seq"],
            2
        );
        durable(&mut js, json!({"filter_subject":"orders.>"}));
        let m = next(&mut js);
        assert_eq!(m.payload, b"one");
        assert_eq!(m.original_subject.as_deref(), Some("orders.new"));
        assert!(m
            .reply
            .as_deref()
            .unwrap()
            .starts_with("$JS.ACK.ORDERS.WORKER.1.1.1."));
        ack(&mut js, m, b"+ACK");
    }
    fs::write(
        temp.0.join("rust-jetstream-v1/state.new"),
        b"incomplete next write",
    )
    .unwrap();
    let mut js = temp.open();
    assert_eq!(js.stats()["messages"], 2);
    assert_eq!(
        api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}))["ack_floor"]["stream_seq"],
        1
    );
    assert_eq!(
        json_msg(one(&mut js, "orders.new", id, b"replacement")),
        json!({"stream":"ORDERS","seq":2,"duplicate":true})
    );
    let m = next(&mut js);
    assert_eq!(m.payload, b"\x00\xff\r\ntwo");
    assert_eq!(m.headers, id);
    ack(&mut js, m, b"+ACK");
    assert_eq!(next(&mut js).headers, b"NATS/1.0 404 No Messages\r\n\r\n");
    assert_eq!(
        json_msg(one(&mut js, "orders.new", &[], b"three"))["seq"],
        3
    );
    assert_eq!(
        api(&mut js, "STREAM.DELETE.ORDERS", json!({}))["success"],
        true
    );
    drop(js);
    assert_eq!(temp.open().stats()["streams"], 0);
}
#[test]
fn failed_commit_never_acknowledges_and_reopens_last_durable_image() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "file");
    fs::create_dir(temp.0.join("rust-jetstream-v1/state.new")).unwrap();
    let response = json_msg(one(&mut js, "orders.a", &[], b"not committed"));
    assert_eq!(response["error"]["code"], 503);
    assert!(js.storage_error().is_some());
    assert_eq!(
        api(&mut js, "STREAM.INFO.ORDERS", json!({}))["error"]["code"],
        503
    );
    drop(js);
    assert_eq!(temp.open().stats()["messages"], 0);
}
#[test]
fn corruption_is_not_treated_as_an_empty_store() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "file");
    drop(js);
    fs::write(temp.0.join("rust-jetstream-v1/state.json"), b"partial").unwrap();
    assert!(Engine::open(&temp.0).is_err());
}
#[test]
fn overlap_limits_update_and_unsupported_options_are_atomic() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "memory");
    assert!(!js.publish("orders", REPLY, &[], b"ignored").handled);
    assert_eq!(
        api(
            &mut js,
            "STREAM.CREATE.B",
            json!({"name":"B","subjects":["orders.*"]})
        )["error"]["err_code"],
        10065
    );
    assert_eq!(
        api(
            &mut js,
            "STREAM.CREATE.B",
            json!({"name":"B","num_replicas":3})
        )["error"]["err_code"],
        10074
    );
    assert!(api(
        &mut js,
        "STREAM.CREATE.B",
        json!({"name":"B","mirror":{"name":"ORDERS","external":{"api":"other"}}})
    )["error"]
        .is_object());
    assert_eq!(
        api(&mut js, "STREAM.NAMES", json!({}))["streams"],
        json!(["ORDERS"])
    );
    let cfg = json!({"name":"ORDERS","storage":"memory","subjects":["orders.>"],"max_msgs":2,"max_msgs_per_subject":1});
    assert_eq!(
        api(&mut js, "STREAM.UPDATE.ORDERS", cfg)["config"]["max_msgs"],
        2
    );
    for (n, s) in ["orders.a", "orders.b", "orders.a"].iter().enumerate() {
        assert_eq!(json_msg(one(&mut js, s, &[], b"msg"))["seq"], n + 1);
    }
    assert_eq!(
        api(&mut js, "STREAM.INFO.ORDERS", json!({}))["state"]["first_seq"],
        2
    );
    assert_eq!(
        api(&mut js, "STREAM.MSG.GET.ORDERS", json!({"seq":1}))["error"]["err_code"],
        10037
    );
    assert_eq!(
        api(
            &mut js,
            "STREAM.MSG.GET.ORDERS",
            json!({"last_by_subj":"orders.a"})
        )["message"]["seq"],
        3
    );
    assert_eq!(
        api(&mut js, "STREAM.PURGE.ORDERS", json!({"keep":1}))["purged"],
        1
    );
    let expected = b"NATS/1.0\r\nNats-Expected-Last-Sequence: 2\r\n\r\n";
    assert_eq!(
        json_msg(one(&mut js, "orders.a", expected, b"not stored"))["error"]["err_code"],
        10071
    );
    assert_eq!(json_msg(one(&mut js, "orders.a", &[], b"msg"))["seq"], 4);
    drop(js);
    assert_eq!(temp.open().stats()["streams"], 0);
}
#[test]
fn waiting_pulls_filter_nak_and_redelivery() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "memory");
    durable(&mut js, json!({"filter_subject":"orders.b"}));
    assert!(js
        .publish(NEXT, REPLY, &[], br#"{"batch":1,"expires":1000000000}"#)
        .messages
        .is_empty());
    assert!(js.publish("orders.a", None, &[], b"A").messages.is_empty());
    let mut got = js.publish("orders.b", None, &[], b"B");
    assert_eq!(got.messages.len(), 1);
    let m = got.messages.pop().unwrap();
    assert_eq!(m.payload, b"B");
    ack(&mut js, m, b"-NAK");
    let redelivered = next(&mut js);
    assert!(redelivered
        .reply
        .as_deref()
        .unwrap()
        .starts_with("$JS.ACK.ORDERS.WORKER.2.2.2."));
    ack(&mut js, redelivered, b"+ACK");
    let info = api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}));
    assert_eq!(info["num_ack_pending"], 0);
    assert_eq!(info["ack_floor"]["stream_seq"], 2);
}
#[test]
fn push_waits_for_interest_and_restores_ack_floor() {
    let t = Temp::new();
    let mut js = t.open();
    create(&mut js, "file");
    durable(&mut js, json!({"deliver_subject":"_DELIVER.inbox"}));
    assert_eq!(json_msg(one(&mut js, "orders.new", &[], b"one"))["seq"], 1);
    assert!(js.tick().is_empty());
    js.update_interest(|dest| dest == "_DELIVER.inbox");
    let mut sent = js.tick();
    assert_eq!(sent.len(), 1);
    let m = sent.pop().unwrap();
    assert_eq!(m.subject, "_DELIVER.inbox");
    assert_eq!(m.original_subject.as_deref(), Some("orders.new"));
    assert_eq!(m.payload, b"one");
    ack(&mut js, m, b"+ACK");
    assert_eq!(
        next(&mut js).headers,
        b"NATS/1.0 409 Consumer is push based\r\n\r\n"
    );
    drop(js);
    let mut js = t.open();
    js.update_interest(|_| true);
    assert!(js.tick().is_empty());
    assert_eq!(
        api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}))["ack_floor"]["stream_seq"],
        1
    );
}
#[test]
fn monitoring_respects_detail_flags() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "memory");
    durable(&mut js, json!({}));
    assert!(js
        .stats_with_details(false, false)
        .get("stream_detail")
        .is_none());
    assert!(js.stats_with_details(true, false)["stream_detail"][0]
        .get("consumer_detail")
        .is_none());
    let monitor = js.stats_with_details(true, true);
    let stream = &monitor["stream_detail"][0];
    assert_eq!(stream["name"], "ORDERS");
    assert_eq!(stream["consumer_detail"][0]["name"], "WORKER");
    assert!(stream["consumer_detail"][0].get("config").is_none());
}
#[test]
fn interest_retains_until_last_matching_consumer_commits() {
    let t = Temp::new();
    let mut js = t.open();
    let cfg =
        json!({"name":"ORDERS","subjects":["orders.*"],"retention":"interest","storage":"memory"});
    assert_eq!(
        api(&mut js, "STREAM.CREATE.ORDERS", cfg)["did_create"],
        true
    );
    assert_eq!(
        json_msg(one(&mut js, "orders.a", &[], b"ignored"))["seq"],
        1
    );
    assert_eq!(js.stats()["messages"], 0);
    durable(&mut js, json!({}));
    assert_eq!(
        api(
            &mut js,
            "CONSUMER.CREATE.ORDERS.B",
            json!({"stream_name":"ORDERS","config":{"durable_name":"B","ack_policy":"explicit","filter_subject":"orders.a"}})
        )["name"],
        "B"
    );
    one(&mut js, "orders.a", &[], b"retained");
    one(&mut js, "orders.b", &[], b"only A");
    let a = next(&mut js);
    ack(&mut js, a, b"+ACK");
    assert_eq!(js.stats()["messages"], 2);
    let b = next(&mut js);
    ack(&mut js, b, b"+ACK");
    assert_eq!(js.stats()["messages"], 1);
    api(&mut js, "CONSUMER.DELETE.ORDERS.B", json!({}));
    assert_eq!(js.stats()["messages"], 0);
}
#[test]
fn workqueue_retries_then_deletes_and_rejects_overlapping_workers() {
    let t = Temp::new();
    let mut js = t.open();
    let cfg =
        json!({"name":"ORDERS","subjects":["orders.>"],"retention":"workqueue","storage":"file"});
    assert_eq!(
        api(&mut js, "STREAM.CREATE.ORDERS", cfg)["did_create"],
        true
    );
    durable(&mut js, json!({"filter_subject":"orders.a.*"}));
    assert_eq!(
        api(
            &mut js,
            "CONSUMER.CREATE.ORDERS.B",
            json!({"stream_name":"ORDERS","config":{"durable_name":"B","ack_policy":"explicit","filter_subject":"orders.a.>"}})
        )["error"]["err_code"],
        10100
    );
    assert_eq!(
        api(
            &mut js,
            "CONSUMER.CREATE.ORDERS.C",
            json!({"stream_name":"ORDERS","config":{"durable_name":"C","ack_policy":"explicit","filter_subject":"orders.b.>"}})
        )["name"],
        "C"
    );
    one(&mut js, "orders.a.1", &[], b"job");
    let first = next(&mut js);
    ack(&mut js, first, b"-NAK");
    assert_eq!(js.stats()["messages"], 1);
    let retry = next(&mut js);
    ack(&mut js, retry, b"+ACK");
    drop(js);
    assert_eq!(t.open().stats()["messages"], 0);
}
#[test]
fn mirror_backfill_uses_source_seq_and_keeps_its_own_history() {
    let t = Temp::new();
    let mut js = t.open();
    let cfg = json!({"name":"ORDERS","subjects":["orders.>"],"first_seq":7,
       "subject_transform":{"src":"orders.>","dest":"archive.>"}});
    assert_eq!(
        api(&mut js, "STREAM.CREATE.ORDERS", cfg)["state"]["first_seq"],
        7
    );
    assert_eq!(json_msg(one(&mut js, "orders.a", &[], b"a"))["seq"], 7);
    assert_eq!(
        api(
            &mut js,
            "STREAM.CREATE.COPY",
            json!({"name":"COPY","mirror":{"name":"ORDERS"}})
        )["did_create"],
        true
    );
    assert_eq!(json_msg(one(&mut js, "orders.b", &[], b"b"))["seq"], 8);
    assert_eq!(api(&mut js, "STREAM.PURGE.ORDERS", json!({}))["purged"], 2);
    drop(js);
    let mut js = t.open();
    for (seq, subject) in [(7, "archive.a"), (8, "archive.b")] {
        assert_eq!(
            api(&mut js, "STREAM.MSG.GET.COPY", json!({"seq":seq}))["message"]["subject"],
            subject
        );
    }
    assert_eq!(js.stats()["messages"], 2);
    assert_eq!(json_msg(one(&mut js, "orders.c", &[], b"c"))["seq"], 9);
    assert_eq!(
        api(&mut js, "STREAM.INFO.COPY", json!({}))["state"]["last_seq"],
        9
    );
}

#[test]
fn consumer_ceiling_rejects_only_new_consumers_and_releases_deleted_slots() {
    let dir = Temp::new();
    let mut engine = dir.open();
    for (name, limit, maximum) in [("DEFAULT", -1, 1000), ("LIMIT", 2, 2)] {
        let created = api(
            &mut engine,
            &format!("STREAM.CREATE.{name}"),
            json!({
                "name":name,"subjects":[name],"storage":"memory","max_consumers":limit
            }),
        );
        assert_eq!(created["did_create"], true, "{created}");
        let add = |js: &mut Engine, i: usize| {
            let key = format!("C{i}");
            api(
                js,
                &format!("CONSUMER.DURABLE.CREATE.{name}.{key}"),
                json!({
                    "stream_name":name,"config":{"durable_name":key,"ack_policy":"explicit"}
                }),
            )
        };
        for i in 0..maximum {
            let r = add(&mut engine, i);
            assert_eq!(r["name"], format!("C{i}"), "{r}");
        }
        assert_eq!(add(&mut engine, 0)["name"], "C0");
        let overflow = add(&mut engine, maximum);
        assert_eq!(overflow["error"]["code"], 400, "{overflow}");
        assert_eq!(overflow["error"]["err_code"], 10026);
        assert_eq!(
            api(
                &mut engine,
                &format!("CONSUMER.DELETE.{name}.C0"),
                json!({})
            )["success"],
            true
        );
        assert_eq!(add(&mut engine, maximum)["name"], format!("C{maximum}"));
    }
}

#[test]
fn pull_batch_count_completion_reports_only_positive_byte_residue_after_data() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "memory");
    durable(&mut js, json!({}));
    let headers = b"NATS/1.0\r\nColor: violet\r\n\r\n";
    let subject = "orders.a";
    let bodies = [b"ordinary first".as_slice(), b"ordinary second".as_slice()];
    for body in bodies {
        one(&mut js, subject, headers, body);
    }

    let result = js.publish(
        NEXT,
        REPLY,
        &[],
        br#"{"batch":2,"max_bytes":4096,"no_wait":true}"#,
    );
    assert!(result.handled);
    let [first, second, done] = result.messages.as_slice() else {
        panic!("expected two deliveries followed by clean completion: {result:?}");
    };
    let mut left = 4096;
    for (msg, body) in [first, second].into_iter().zip(bodies) {
        assert_eq!(msg.original_subject.as_deref(), Some(subject));
        assert_eq!(msg.headers, headers);
        assert_eq!(msg.payload, body);
        left -= subject.len() + msg.reply.as_deref().unwrap().len() + headers.len() + body.len();
    }
    assert_eq!(done.subject, REPLY.unwrap());
    assert!(done.original_subject.is_none() && done.reply.is_none() && done.payload.is_empty());
    assert_eq!(
        done.headers,
        format!("NATS/1.0 409 Batch Completed\r\nNats-Pending-Messages: 0\r\nNats-Pending-Bytes: {left}\r\n\r\n").as_bytes()
    );
    let info = api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}));
    assert_eq!(
        (
            info["num_waiting"].as_u64(),
            info["num_ack_pending"].as_u64()
        ),
        (Some(0), Some(2))
    );
    assert_eq!(info["delivered"]["stream_seq"], 2);
    assert_eq!(info["ack_floor"]["stream_seq"], 0);
    ack(&mut js, first.clone(), b"+ACK");
    ack(&mut js, second.clone(), b"+ACK");
    let info = api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}));
    assert_eq!(info["ack_floor"]["stream_seq"], 2);

    one(&mut js, subject, headers, b"no budget specified");
    let third = next(&mut js);
    assert_eq!(third.payload, b"no budget specified");
}

#[test]
fn last_per_subject_starts_immediately_before_the_first_selected_message() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "memory");
    for subject in [
        "orders.other",
        "orders.key.a",
        "orders.key.a",
        "orders.key.b",
        "orders.key.a",
    ] {
        one(&mut js, subject, &[], subject.as_bytes());
    }
    durable(
        &mut js,
        json!({
            "deliver_policy":"last_per_subject", "filter_subject":"orders.key.*",
        }),
    );
    let info = api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}));
    assert_eq!(info["delivered"], json!({"consumer_seq":0,"stream_seq":3}));
    assert_eq!(info["ack_floor"], json!({"consumer_seq":0,"stream_seq":3}));
    assert_eq!(info["num_pending"], 2);
    for subject in ["orders.key.b", "orders.key.b"] {
        one(&mut js, subject, &[], subject.as_bytes());
    }
    for seq in [4, 5, 6, 7] {
        let got = next(&mut js);
        let reply = got.reply.as_deref().unwrap();
        assert_eq!(
            reply.split('.').nth(5).unwrap().parse::<u64>().unwrap(),
            seq
        );
        ack(&mut js, got, b"+ACK");
    }
}

#[test]
fn last_per_subject_with_no_matching_history_still_receives_every_live_match() {
    let temp = Temp::new();
    let mut js = temp.open();
    create(&mut js, "memory");
    for _ in 0..3 {
        one(&mut js, "orders.other", &[], b"not selected");
    }
    durable(
        &mut js,
        json!({
            "deliver_policy":"last_per_subject", "filter_subject":"orders.key.*",
        }),
    );
    let info = api(&mut js, "CONSUMER.INFO.ORDERS.WORKER", json!({}));
    assert_eq!(info["delivered"], json!({"consumer_seq":0,"stream_seq":2}));
    assert_eq!(info["ack_floor"], json!({"consumer_seq":0,"stream_seq":2}));
    assert_eq!(info["num_pending"], 0);
    for body in [b"one", b"two"] {
        one(&mut js, "orders.key.a", &[], body);
    }
    for body in [b"one", b"two"] {
        let got = next(&mut js);
        assert_eq!(got.payload, body);
        ack(&mut js, got, b"+ACK");
    }
}
