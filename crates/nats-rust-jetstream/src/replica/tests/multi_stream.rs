// SPDX-License-Identifier: Apache-2.0
//! Replay real R3 operations at identical timestamps on two independent streams.
use super::*;

const NAMES: [&str; 2] = ["ORDERS", "RETURNS"];

fn create(app: &mut Replica, stream: &str) {
    app.apply(
        10,
        &Command::Create {
            name: stream.into(),
            config: json!({"name":stream, "storage":"file", "num_replicas":3,
                       "subjects":[format!("{stream}.*")]}),
        },
    )
    .unwrap();
}

fn catalog() -> Replica {
    let mut app = Replica::catalog();
    for name in NAMES {
        create(&mut app, name);
    }
    app
}

fn durable(stream: &str, op: ConsumerOp) -> Command {
    Command::Consumer {
        stream: stream.into(),
        name: "WORK".into(),
        op,
    }
}

fn configure(stream: &str) -> Command {
    durable(
        stream,
        ConsumerOp::Create {
            config: json!({"durable_name":"WORK","num_replicas":3,"ack_policy":"explicit"}),
        },
    )
}

fn publish(stream: &str, seq: u8) -> Command {
    Command::Publish {
        subject: format!("{stream}.item"),
        headers: format!("NATS/1.0\r\nNats-Msg-Id: shared-{seq}\r\n\r\n").into_bytes(),
        payload: vec![0, stream.as_bytes()[0], seq, 255],
    }
}

fn token(app: &mut Replica, stream: &str) -> String {
    let msg = app.apply(10, &durable(stream, ConsumerOp::Pull)).unwrap();
    assert_eq!(msg["subject"], format!("{stream}.item"));
    msg["reply"].as_str().unwrap().to_owned()
}

fn ack(stream: &str, token: &str) -> Command {
    durable(
        stream,
        ConsumerOp::Ack {
            token: token.into(),
        },
    )
}

fn position(app: &mut Replica, stream: &str) -> [u64; 6] {
    let info = app.apply(10, &durable(stream, ConsumerOp::Info)).unwrap();
    assert_eq!(info["stream_name"], stream);
    [
        info["delivered"]["consumer_seq"].as_u64().unwrap(),
        info["delivered"]["stream_seq"].as_u64().unwrap(),
        info["ack_floor"]["consumer_seq"].as_u64().unwrap(),
        info["ack_floor"]["stream_seq"].as_u64().unwrap(),
        info["num_ack_pending"].as_u64().unwrap(),
        info["num_pending"].as_u64().unwrap(),
    ]
}

fn round_trip(app: &Replica) -> Replica {
    let bytes = app.checkpoint().unwrap();
    let replay = Replica::restore(&bytes).unwrap();
    assert_eq!(replay.checkpoint().unwrap(), bytes);
    replay
}

fn delete(stream: &str) -> Command {
    serde_json::from_value(json!({"Delete":{"name":stream}}))
        .expect("stream deletion must be a replicated command")
}

#[test]
fn same_durable_and_message_ids_have_independent_holes() {
    let [a, b] = NAMES;
    let mut app = catalog();
    for name in [b, a] {
        app.apply(10, &configure(name))
            .expect("one WORK per stream");
    }
    let mut issued = Vec::new();
    for seq in 1..=4 {
        for name in NAMES {
            let put = publish(name, seq);
            let out = app.apply(10, &put).unwrap();
            assert_eq!(out["stream"], name);
            assert_eq!(out["seq"], seq);
            assert_eq!(app.apply(10, &put).unwrap()["duplicate"], true);
        }
        issued.push(NAMES.map(|name| token(&mut app, name)));
        app = round_trip(&app);
    }
    for (i, tokens) in issued.iter().enumerate() {
        for (j, name) in NAMES.iter().enumerate() {
            let bytes = app.checkpoint().unwrap();
            assert_eq!(
                app.apply(10, &ack(name, &tokens[1 - j])).unwrap_err()["err_code"],
                10003
            );
            assert_eq!(app.checkpoint().unwrap(), bytes);
            if i != j + 1 {
                app.apply(10, &ack(name, &tokens[j])).unwrap();
            }
        }
    }
    let mut app = round_trip(&app);
    assert_eq!(position(&mut app, a), [4, 4, 1, 1, 1, 0]);
    assert_eq!(position(&mut app, b), [4, 4, 2, 2, 1, 0]);
    for _ in 0..2 {
        app.apply(10, &ack(b, &issued[2][1])).unwrap();
        app.apply(10, &configure(a)).unwrap();
        app = round_trip(&app);
        assert_eq!(position(&mut app, b), [4, 4, 4, 4, 0, 0]);
        assert_eq!(position(&mut app, a), [4, 4, 1, 1, 1, 0]);
    }
}

#[test]
fn legacy_rejected_create_stays_rejected_when_replayed() {
    let mut app = catalog();
    let legacy = |stream| {
        serde_json::from_value::<Command>(json!({
            "Consumer":{"stream":stream,"name":"WORK","op":{"Create":{"config":{
                "durable_name":"WORK","num_replicas":3,"ack_policy":"explicit"
            }}}}
        }))
        .unwrap()
    };
    app.apply(10, &legacy(NAMES[0])).unwrap();
    let mut app = round_trip(&app);
    let before = app.checkpoint().unwrap();
    assert_eq!(
        app.apply(10, &legacy(NAMES[1])).unwrap_err()["err_code"],
        10026
    );
    assert_eq!(before, app.checkpoint().unwrap());
    app.apply(10, &configure(NAMES[1]))
        .expect("new log may admit a second stream");
    round_trip(&app);
}

#[test]
fn delete_removes_only_its_stream_and_rejects_old_ack_after_recreation() {
    let [a, b] = NAMES;
    let mut app = catalog();
    app.apply(10, &configure(a)).unwrap();
    app.apply(10, &publish(a, 1)).unwrap();
    let old = token(&mut app, a);
    app.apply(10, &publish(b, 1)).unwrap();
    let delete = delete(a);
    assert_eq!(app.apply(10, &delete).unwrap(), json!({"success":true}));
    let mut app = round_trip(&app);
    assert!(!app.catalog_subjects().matches("ORDERS.item"));
    assert!(app.catalog_subjects().matches("RETURNS.item"));
    assert_eq!(app.apply(10, &delete).unwrap_err()["err_code"], 10059);
    assert_eq!(app.apply(10, &ack(a, &old)).unwrap_err()["err_code"], 10059);
    assert_eq!(app.apply(10, &publish(b, 1)).unwrap()["duplicate"], true);
    create(&mut app, a);
    app.apply(10, &configure(a)).unwrap();
    assert_eq!(app.apply(10, &publish(a, 1)).unwrap()["seq"], 1);
    let new = token(&mut app, a);
    assert_ne!(new, old);
    assert_eq!(app.apply(10, &ack(a, &old)).unwrap_err()["err_code"], 10003);
    assert_eq!(position(&mut app, a), [1, 1, 0, 0, 1, 0]);
    app.apply(10, &ack(a, &new)).unwrap();
    assert!(Replica::default().apply(10, &delete).is_err());
}
#[test]
fn every_history_must_match_its_stream_and_version() {
    let [a, b] = NAMES;
    let mut app = catalog();
    for name in [b, a] {
        app.apply(10, &configure(name)).unwrap();
        app.apply(10, &publish(name, 1)).unwrap();
        let reply = token(&mut app, name);
        if name == b {
            app.apply(10, &ack(b, &reply)).unwrap();
        }
    }
    let mut image: Value = serde_json::from_slice(&app.checkpoint().unwrap()).unwrap();
    assert_eq!(image["version"], 5);
    assert_eq!(image["history"][0]["stream"], a);
    assert_eq!(image["history"][1]["stream"], b);
    let rejected =
        |image: &Value| assert!(Replica::restore(&serde_json::to_vec(image).unwrap()).is_err());
    for (path, value) in [
        ("/version", json!(3)),
        ("/version", json!(4)),
        ("/history", json!(null)),
        ("/history", json!([image["history"][0]])),
        (
            "/history",
            json!([image["history"][1], image["history"][0]]),
        ),
        ("/history/0/stream", json!(b)),
        ("/history/1/stream", json!("MISSING")),
        ("/history/1/name", json!("OTHER")),
        ("/history/1/issued/0/seq", json!(2)),
        ("/history/1/issued/0/settled", json!(null)),
        ("/state/streams/RETURNS/consumers/WORK/floor", json!(0)),
        ("/state/streams/RETURNS/consumers", json!({})),
        (
            "/state/streams/ORDERS/config/subjects",
            json!(["RETURNS.*"]),
        ),
    ] {
        let mut broken = image.clone();
        *broken.pointer_mut(path).unwrap() = value;
        rejected(&broken);
    }
    // One compact receipt, one still-pending ticket on another stream.
    image["history"][1]["issued"] = json!([]);
    image["history"][1]["receipts"] = json!([[1, 10, 0, 10]]);
    let mut app = Replica::restore(&serde_json::to_vec(&image).unwrap()).unwrap();
    round_trip(&app);
    app.apply(10, &delete(a)).unwrap();
    let single: Value = serde_json::from_slice(&app.checkpoint().unwrap()).unwrap();
    assert_eq!(single["version"], 4);
    assert_eq!(single["history"]["stream"], b);
    let mut app = round_trip(&app);
    app.apply(10, &ack(b, "$JS.ACK.RETURNS.WORK.1.1.1.10.0"))
        .unwrap();
    assert_eq!(position(&mut app, b), [1, 1, 1, 1, 0, 0]);
}

#[test]
fn a_parked_pull_cannot_consume_a_new_stream_with_the_same_name() {
    let a = NAMES[0];
    let mut app = catalog();
    app.apply(10, &configure(a)).unwrap();
    let empty = app.apply(10, &durable(a, ConsumerOp::Pull)).unwrap_err();
    assert_eq!(empty["err_code"], 10037);
    let created = empty["created"]
        .as_u64()
        .expect("bind empty pull to its original consumer");
    let retry: Command = serde_json::from_value(json!({
        "Consumer":{"stream":a,"name":"WORK","op":{"ResumePull":{"created":created}}}
    }))
    .unwrap();
    assert_eq!(app.apply(10, &retry).unwrap_err(), empty);
    app.apply(10, &delete(a)).unwrap();
    create(&mut app, a);
    app.apply(10, &configure(a)).unwrap();
    app.apply(10, &publish(a, 1)).unwrap();
    let mut app = round_trip(&app);
    let before = app.checkpoint().unwrap();
    assert_eq!(app.apply(10, &retry).unwrap_err()["err_code"], 10014);
    assert_eq!(before, app.checkpoint().unwrap());
    assert_eq!(position(&mut app, a), [0, 0, 0, 0, 0, 1]);
}
#[test]
fn delivery_retry_budget_is_local_and_never_evicts_the_other_history() {
    let [a, b] = NAMES;
    let mut app = catalog();
    for name in NAMES {
        app.apply(10, &configure(name)).unwrap();
        app.apply(10, &publish(name, 1)).unwrap();
    }
    let first = token(&mut app, a);
    for i in 1..=4096 {
        let msg = app
            .apply(10 + i * 30_000_000_000, &durable(a, ConsumerOp::Pull))
            .unwrap();
        assert!(msg["reply"].as_str().unwrap().starts_with(&format!(
            "$JS.ACK.ORDERS.WORK.{}.1.{}.",
            i + 1,
            i + 1
        )));
    }
    let mut app = round_trip(&app);
    let exhausted = app
        .apply(10 + 4097 * 30_000_000_000, &durable(a, ConsumerOp::Pull))
        .unwrap_err();
    assert_eq!(
        (exhausted["code"].as_u64(), exhausted["err_code"].as_u64()),
        (Some(503), Some(10008))
    );
    let reply = token(&mut app, b);
    app.apply(10, &ack(b, &reply)).unwrap();
    assert_eq!(position(&mut app, b), [1, 1, 1, 1, 0, 0]);
    assert_eq!(position(&mut app, a), [4097, 1, 0, 0, 1, 0]);
    // Even after folding, a lost first confirmation can be reconciled.
    app.apply(10, &ack(a, &first)).unwrap();
    let mut app = round_trip(&app);
    assert_eq!(position(&mut app, a), [4097, 1, 4097, 1, 0, 0]);
    assert_eq!(position(&mut app, b), [1, 1, 1, 1, 0, 0]);
}

#[test]
fn one_durable_limit_is_enforced_on_each_stream_including_after_deletion() {
    let [a, b] = NAMES;
    let mut app = catalog();
    for name in NAMES {
        app.apply(10, &configure(name)).unwrap();
    }
    for name in [a, b] {
        let second = Command::Consumer {
            stream: name.into(),
            name: "SECOND".into(),
            op: ConsumerOp::Create {
                config: json!({
                    "durable_name":"SECOND", "num_replicas":3, "ack_policy":"explicit"
                }),
            },
        };
        let mut app_at_limit = round_trip(&app);
        let before = app_at_limit.checkpoint().unwrap();
        assert_eq!(
            app_at_limit.apply(10, &second).unwrap_err()["err_code"],
            10026
        );
        assert_eq!(app_at_limit.checkpoint().unwrap(), before);
        app.apply(10, &delete(name)).unwrap();
    }
    let mut empty = round_trip(&app);
    assert_eq!(
        serde_json::from_slice::<Value>(&empty.checkpoint().unwrap()).unwrap()["version"],
        2
    );
    create(&mut empty, a);
    empty.apply(10, &configure(a)).unwrap();
    assert_eq!(position(&mut empty, a), [0; 6]);
}
#[test]
fn create_keeps_the_disk_operation_name_and_records_its_scope() {
    let mut app = catalog();
    let first = configure(NAMES[0]);
    let value = serde_json::to_value(&first).unwrap();
    let op = &value["Consumer"]["op"];
    let config = json!({"durable_name":"WORK","num_replicas":3,"ack_policy":"explicit"});
    assert_eq!(
        op["Create"]["config"], config,
        "committed Create must remain inspectable"
    );
    assert_eq!(op, &json!({"Create":{"config":config,"scope":"stream"}}));
    let historical = json!({"Create":{"config":config}});
    let old = serde_json::from_value::<ConsumerOp>(historical.clone()).unwrap();
    assert_eq!(serde_json::to_value(&old).unwrap(), historical);
    app.apply(10, &durable(NAMES[0], old.clone())).unwrap();
    assert_eq!(
        app.apply(10, &durable(NAMES[1], old)).unwrap_err()["err_code"],
        10026
    );
    let second = serde_json::to_vec(&configure(NAMES[1])).unwrap();
    app.apply(10, &serde_json::from_slice(&second).unwrap())
        .unwrap();
    round_trip(&app);
    for scope in [
        Value::Null,
        json!(""),
        json!(true),
        json!("global"),
        json!("other"),
    ] {
        let invalid = json!({"Create":{"config":config,"scope":scope}});
        assert!(serde_json::from_value::<ConsumerOp>(invalid).is_err());
    }
}
