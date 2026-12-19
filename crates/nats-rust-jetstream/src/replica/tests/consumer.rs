// SPDX-License-Identifier: Apache-2.0
//! Exercise the actual serialized replicated operation and checkpoint, without a socket.
use super::*;

fn create_config() -> Value {
    json!({"name":"WORK","durable_name":"WORK","deliver_policy":"all","ack_policy":"explicit",
           "replay_policy":"instant","num_replicas":3,"ack_wait":0,"idle_heartbeat":0,"inactive_threshold":0})
}

fn operation(op: Value) -> Command {
    serde_json::from_value(json!({"Consumer":{"stream":"CASE","name":"WORK","op":op}}))
        .expect("the Raft request must carry this R3 consumer operation")
}

fn setup() -> Replica {
    let mut app = Replica::catalog();
    app.apply(10, &Command::Create {
        name:"CASE".into(),
        config:json!({"name":"CASE","num_replicas":3,"storage":"file","subjects":["events.>"]}),
    }).unwrap();
    for n in 1..=5 {
        app.apply(
            10 + n,
            &Command::Publish {
                subject: "events.a".into(),
                headers: b"NATS/1.0\r\nX-ID: 3\r\n\r\n".to_vec(),
                payload: vec![0, 255, n as u8],
            },
        )
        .unwrap();
    }
    app
}

fn apply(app: &mut Replica, now: u64, op: Value) -> Value {
    app.apply(now, &operation(op)).unwrap()
}

fn position(v: &Value) -> Vec<u64> {
    vec![
        v["delivered"]["consumer_seq"].as_u64().unwrap(),
        v["delivered"]["stream_seq"].as_u64().unwrap(),
        v["ack_floor"]["consumer_seq"].as_u64().unwrap(),
        v["ack_floor"]["stream_seq"].as_u64().unwrap(),
        v["num_ack_pending"].as_u64().unwrap(),
        v["num_pending"].as_u64().unwrap(),
    ]
}

#[test]
fn replicated_pull_replays_lost_confirmations_and_preserves_ack_holes() {
    let mut app = setup();
    let create = json!({"Create":{"config":create_config()}});
    let initial = apply(&mut app, 20, create.clone());
    assert_eq!(initial["config"]["num_replicas"], 3);
    assert_eq!(position(&initial), [0, 0, 0, 0, 0, 5]);
    let stream = app
        .apply(
            20,
            &Command::Info {
                name: "CASE".into(),
            },
        )
        .unwrap();
    assert_eq!(stream["state"]["consumer_count"], 1);
    let first = apply(&mut app, 21, json!("Pull"));
    assert_eq!(first["subject"], "events.a");
    assert_eq!(first["data"], "AP8B");
    assert_eq!(first["reply"], "$JS.ACK.CASE.WORK.1.1.1.11.4");
    let ack = json!({"Ack":{"token":first["reply"]}});
    // Commit but discard the first confirmation. Retry on a reconstituted machine.
    drop(app.apply(22, &operation(ack.clone())).unwrap());
    let bytes = app.checkpoint().unwrap();
    let mut app = Replica::restore(&bytes).unwrap();
    assert_eq!(apply(&mut app, 22, ack), json!({"acknowledged":true}));
    assert_eq!(app.checkpoint().unwrap(), bytes);
    let two = apply(&mut app, 23, json!("Pull"));
    let three = apply(&mut app, 24, json!("Pull"));
    assert_eq!(
        apply(&mut app, 25, json!({"Ack":{"token":three["reply"]}})),
        json!({"acknowledged":true})
    );
    let view = apply(&mut app, 26, create);
    assert_eq!(view["created"], initial["created"]);
    assert_eq!(position(&view), [3, 3, 1, 1, 1, 2]);
    let mut app = Replica::restore(&app.checkpoint().unwrap()).unwrap();
    apply(&mut app, 27, json!({"Ack":{"token":two["reply"]}}));
    assert_eq!(
        position(&apply(&mut app, 28, json!("Info"))),
        [3, 3, 3, 3, 0, 2]
    );
    assert_eq!(
        apply(&mut app, 29, json!("Pull"))["reply"],
        "$JS.ACK.CASE.WORK.1.4.4.14.1"
    );
}

#[test]
fn pending_redelivers_by_committed_time_and_either_real_attempt_can_ack() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let first = apply(&mut app, 30, json!("Pull"));
    let deadline = 30 + 30_000_000_000;
    let stored = app.checkpoint().unwrap();
    let mut before = Replica::restore(&stored).unwrap();
    assert_eq!(
        apply(&mut before, deadline - 1, json!("Pull"))["reply"],
        "$JS.ACK.CASE.WORK.1.2.2.12.3"
    );
    let mut after = Replica::restore(&stored).unwrap();
    let retry = apply(&mut after, deadline, json!("Pull"));
    assert_eq!(retry["reply"], "$JS.ACK.CASE.WORK.2.1.2.11.4");
    assert_eq!(
        position(&apply(&mut after, 0, json!("Info"))),
        [2, 1, 0, 0, 1, 4]
    );
    for (a, b) in [(&first, &retry), (&retry, &first)] {
        let mut copy = Replica::restore(&after.checkpoint().unwrap()).unwrap();
        for msg in [a, b] {
            apply(
                &mut copy,
                deadline + 1,
                json!({"Ack":{"token":msg["reply"]}}),
            );
            assert_eq!(
                position(&apply(&mut copy, 0, json!("Info"))),
                [2, 1, 2, 1, 0, 4]
            );
        }
    }
}
#[test]
fn profile_is_explicit_and_a_retry_cannot_reconfigure_or_replace_work() {
    let mut app = setup();
    let legacy = app.checkpoint().unwrap();
    let original = create_config();
    assert!(config::consumer("WORK", &original).is_err());
    let mut fixed = Replica::default();
    fixed.apply(10, &Command::Create {name:"CASE".into(),
        config:json!({"name":"CASE","num_replicas":3,"storage":"file","subjects":["events.>"]}),
    }).unwrap();
    let create = |cfg: &Value| operation(json!({"Create":{"config":cfg}}));
    assert!(fixed.apply(15, &create(&original)).is_err());
    for (key, candidate) in [
        ("num_replicas", json!(0)),
        ("num_replicas", json!(1)),
        ("num_replicas", json!(2)),
        ("ack_policy", json!("all")),
        ("ack_policy", json!("none")),
        ("durable_name", json!("")),
        ("name", json!("OTHER")),
        ("filter_subject", json!("events.a")),
        ("deliver_subject", json!("out")),
        ("deliver_policy", json!("new")),
        ("replay_policy", json!("original")),
        ("inactive_threshold", json!(1)),
        ("mem_storage", json!(true)),
        ("headers_only", json!(true)),
        ("max_deliver", json!(2)),
        ("max_ack_pending", json!(1)),
    ] {
        let mut cfg = original.clone();
        cfg[key] = candidate;
        assert!(app.apply(15, &create(&cfg)).is_err(), "accepted {cfg}");
        assert_eq!(app.checkpoint().unwrap(), legacy);
    }
    let mut app = Replica::restore(&legacy).unwrap();
    app.apply(20, &create(&original)).unwrap();
    let msg = apply(&mut app, 21, json!("Pull"));
    let active = app.checkpoint().unwrap();
    let mut changed = original.clone();
    changed["ack_wait"] = json!(100);
    assert_eq!(
        app.apply(21, &create(&changed)).unwrap_err()["err_code"],
        10148
    );
    let other = Command::Consumer {
        stream: "CASE".into(),
        name: "OTHER".into(),
        op: ConsumerOp::Create {
            config: json!({"durable_name":"OTHER","ack_policy":"explicit","num_replicas":3}),
        },
    };
    assert_eq!(app.apply(21, &other).unwrap_err()["err_code"], 10026);
    assert_eq!(
        position(&app.apply(21, &create(&original)).unwrap()),
        [1, 1, 0, 0, 1, 4]
    );
    assert_eq!(app.checkpoint().unwrap(), active);
    apply(&mut app, 22, json!({"Ack":{"token":msg["reply"]}}));
}

#[test]
fn ack_must_match_an_issued_delivery_even_after_settlement() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let first = apply(&mut app, 21, json!("Pull"));
    let second = apply(&mut app, 22, json!("Pull"));
    for floor in 0..=1 {
        let before = app.checkpoint().unwrap();
        for token in [
            "$JS.ACK.CASE.WORK.1.1.0.11.4",
            "$JS.ACK.CASE.WORK.1.1.3.11.4",
            "$JS.ACK.CASE.WORK.1.2.1.11.4",
            "$JS.ACK.CASE.WORK.2.1.1.11.4",
            "$JS.ACK.CASE.WORK.1.1.1.12.4",
            "$JS.ACK.CASE.WORK.1.1.1.11.0",
            "$JS.ACK.CASE.OTHER.1.1.1.11.4",
        ] {
            assert!(app
                .apply(22, &operation(json!({"Ack":{"token":token}})))
                .is_err());
            assert_eq!(app.checkpoint().unwrap(), before);
        }
        assert_eq!(
            position(&apply(&mut app, 22, json!("Info"))),
            [2, 2, floor, floor, 2 - floor, 3]
        );
        apply(&mut app, 22, json!({"Ack":{"token":first["reply"]}}));
    }
    apply(&mut app, 23, json!({"Ack":{"token":second["reply"]}}));
    assert_eq!(
        position(&apply(&mut app, 24, json!("Info"))),
        [2, 2, 2, 2, 0, 3]
    );
}

#[test]
fn checkpoint_requires_matching_tickets_positions_deadlines_and_profile() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let msg = apply(&mut app, 21, json!("Pull"));
    apply(&mut app, 22, json!("Pull"));
    apply(&mut app, 23, json!({"Ack":{"token":msg["reply"]}}));
    let bytes = app.checkpoint().unwrap();
    let snapshot: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(snapshot["version"], 3);
    assert_eq!(
        Replica::restore(&bytes).unwrap().checkpoint().unwrap(),
        bytes
    );
    for (key, invalid) in [
        ("/version", json!(2)),
        ("/history/stream", json!("OTHER")),
        ("/history/issued/1/seq", json!(1)),
        ("/history/issued/0/settled", json!(19)),
        ("/history/issued/0/pending", json!(3)),
        ("/history/issued/1/pending", json!(2)),
        ("/history/issued/0/attempt", json!(2)),
        ("/state/streams/CASE/consumers/WORK/floor", json!(2)),
        ("/state/streams/CASE/consumers/WORK/stream_floor", json!(0)),
        ("/state/streams/CASE/consumers/WORK/delivery", json!(3)),
        (
            "/state/streams/CASE/consumers/WORK/config/num_replicas",
            json!(1),
        ),
        (
            "/state/streams/CASE/consumers/WORK/pending/2/deadline",
            json!(100),
        ),
        ("/state/streams/CASE/consumers/WORK/last_ack", json!(0)),
        ("/state/streams/CASE/consumers/WORK/cursor", json!(1)),
    ] {
        let mut bad = snapshot.clone();
        let cell = bad.pointer_mut(key).unwrap();
        assert_ne!(*cell, invalid);
        *cell = invalid;
        assert!(
            Replica::restore(&serde_json::to_vec(&bad).unwrap()).is_err(),
            "accepted {key}"
        );
    }
    let mut legacy = snapshot;
    legacy.as_object_mut().unwrap().remove("history");
    legacy["version"] = json!(2);
    assert!(Replica::restore(&serde_json::to_vec(&legacy).unwrap()).is_err());
}
#[test]
fn every_ack_order_survives_a_restart_after_each_step() {
    // Independent model of the contiguous acknowledged prefix. Explore
    // all 120 orders, including a lost confirmation at every boundary.
    fn explore(app: &mut Replica, pending: &[bool; 5], tickets: &[Value]) -> usize {
        let mut leaves = 0;
        for (i, outstanding) in pending.iter().enumerate() {
            if !outstanding {
                continue;
            }
            let mut branch = Replica::restore(&app.checkpoint().unwrap()).unwrap();
            let ack = json!({"Ack":{"token":tickets[i]["reply"]}});
            apply(&mut branch, 100, ack.clone());
            let bytes = branch.checkpoint().unwrap();
            let mut restored = Replica::restore(&bytes).unwrap();
            apply(&mut restored, 99, ack);
            assert_eq!(restored.checkpoint().unwrap(), bytes);
            let mut next = *pending;
            next[i] = false;
            let floor = next.iter().take_while(|&&x| !x).count() as u64;
            let count = next.iter().filter(|&&x| x).count() as u64;
            assert_eq!(
                position(&apply(&mut restored, 100, json!("Info"))),
                [5, 5, floor, floor, count, 0]
            );
            leaves += explore(&mut restored, &next, tickets);
        }
        leaves.max(1)
    }
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config": create_config()}}));
    let issued: Vec<_> = (21..=25)
        .map(|t| apply(&mut app, t, json!("Pull")))
        .collect();
    let empty = app.apply(30, &operation(json!("Pull"))).unwrap_err();
    assert_eq!(empty["err_code"], 10037);
    assert_eq!(empty["retry_ns"], 30_000_000_000u64 - 9);
    assert_eq!(explore(&mut app, &[true; 5], &issued), 120);
}

#[test]
fn stream_retention_cannot_remove_the_record_behind_a_replicated_ack() {
    for (k, v) in [
        ("max_msgs", json!(1)),
        ("max_msgs_per_subject", json!(1)),
        ("max_bytes", json!(4096)),
        ("allow_rollup_hdrs", json!(true)),
        ("first_seq", json!(10)),
    ] {
        let mut app = Replica::catalog();
        let config =
            json!({"name":"CASE","num_replicas":3,"storage":"file","subjects":["events.>"],k:v});
        app.apply(
            1,
            &Command::Create {
                name: "CASE".into(),
                config,
            },
        )
        .unwrap();
        let before = app.checkpoint().unwrap();
        let result = app.apply(1, &operation(json!({"Create":{"config":create_config()}})));
        assert!(result.is_err(), "accepted {k}");
        assert_eq!(app.checkpoint().unwrap(), before);
    }
}
#[test]
fn folded_deliveries_cross_the_old_log_limit_without_weakening_duplicate_ack_matching() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let mut first = None;
    let mut waiting = None;
    let mut now = 21;
    for seq in 1..=4100 {
        if seq > 5 {
            app.apply(
                now,
                &Command::Publish {
                    subject: "events.a".into(),
                    headers: vec![],
                    payload: seq.to_string().into_bytes(),
                },
            )
            .unwrap();
        }
        now += 1;
        let item = app
            .apply(now, &operation(json!("Pull")))
            .unwrap_or_else(|e| panic!("delivery {seq} rejected with a settled prefix: {e}"));
        assert!(item["reply"]
            .as_str()
            .unwrap()
            .contains(&format!(".1.{seq}.{seq}.")));
        let ack = json!({"Ack":{"token":item["reply"]}});
        if seq == 1 {
            first = Some(ack.clone());
        }
        if seq == 4095 {
            waiting = Some(ack);
        } else {
            apply(&mut app, now, ack);
        }
    }
    let bytes = app.checkpoint().unwrap();
    let mut app = Replica::restore(&bytes).unwrap();
    assert_eq!(
        position(&apply(&mut app, now, json!("Info"))),
        [4100, 4100, 4094, 4094, 1, 0]
    );
    let first = first.unwrap();
    apply(&mut app, now, first.clone());
    assert_eq!(app.checkpoint().unwrap(), bytes);
    let token = first["Ack"]["token"].as_str().unwrap();
    let bad = format!("{}.3", token.rsplit_once('.').unwrap().0);
    assert!(app
        .apply(now, &operation(json!({"Ack":{"token":bad}})))
        .is_err());
    assert_eq!(app.checkpoint().unwrap(), bytes);
    apply(&mut app, now + 1, waiting.unwrap());
    let mut restored = Replica::restore(&app.checkpoint().unwrap()).unwrap();
    assert_eq!(
        position(&apply(&mut restored, now, json!("Info"))),
        [4100, 4100, 4100, 4100, 0, 0]
    );
}
#[test]
fn the_oldest_hole_and_interleaved_retry_survive_two_full_delivery_windows() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let first = apply(&mut app, 30, json!("Pull"));
    let deadline = 30 + 30_000_000_000;
    let retry = apply(&mut app, deadline, json!("Pull"));
    assert_eq!(retry["reply"], "$JS.ACK.CASE.WORK.2.1.2.11.4");
    apply(&mut app, deadline, json!({"Ack":{"token":retry["reply"]}}));
    let hole = apply(&mut app, deadline, json!("Pull"));
    assert_eq!(hole["reply"], "$JS.ACK.CASE.WORK.1.2.3.12.3");
    let mut token = None;
    for seq in 3..=8196 {
        let now = deadline + seq;
        if seq > 5 {
            app.apply(
                now,
                &Command::Publish {
                    subject: "events.a".into(),
                    headers: vec![],
                    payload: seq.to_be_bytes().to_vec(),
                },
            )
            .unwrap();
        }
        let item = app
            .apply(now, &operation(json!("Pull")))
            .unwrap_or_else(|e| panic!("cannot deliver {seq} with only one pending hole: {e}"));
        assert!(item["reply"]
            .as_str()
            .unwrap()
            .contains(&format!(".1.{seq}.{}.", seq + 1)));
        if seq == 4097 {
            token = Some(item["reply"].clone());
        }
        apply(&mut app, now, json!({"Ack":{"token":item["reply"]}}));
    }
    let bytes = app.checkpoint().unwrap();
    let mut restored = Replica::restore(&bytes).unwrap();
    let expected = [8197, 8196, 2, 1, 1, 0];
    let last = deadline + 8196;
    for previous in [&first["reply"], &retry["reply"], &token.unwrap()] {
        apply(&mut restored, last, json!({"Ack":{"token":previous}}));
        assert_eq!(
            position(&apply(&mut restored, last, json!("Info"))),
            expected
        );
        assert_eq!(restored.checkpoint().unwrap(), bytes);
    }
    let wrong = retry["reply"]
        .as_str()
        .unwrap()
        .replace(".2.1.2.", ".1.1.2.");
    assert!(restored
        .apply(last, &operation(json!({"Ack":{"token":wrong}})))
        .is_err());
    assert_eq!(restored.checkpoint().unwrap(), bytes);
    let due = deadline + 30_000_000_000;
    let repeated = apply(&mut restored, due, json!("Pull"));
    assert_eq!(repeated["reply"], "$JS.ACK.CASE.WORK.2.2.8198.12.0");
    let snapshot = restored.checkpoint().unwrap();
    for ack in [hole, repeated] {
        let mut copy = Replica::restore(&snapshot).unwrap();
        apply(&mut copy, due + 1, json!({"Ack":{"token":ack["reply"]}}));
        let mut cold = Replica::restore(&copy.checkpoint().unwrap()).unwrap();
        assert_eq!(
            position(&apply(&mut cold, due + 1, json!("Info"))),
            [8198, 8196, 8198, 8196, 0, 0]
        );
    }
}
#[test]
fn versioned_first_attempts_are_bounded_by_the_records_and_preserve_delivery_order() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let a = apply(&mut app, 21, json!("Pull"));
    let b = apply(&mut app, 22, json!("Pull"));
    apply(&mut app, 23, json!({"Ack":{"token":b["reply"]}}));
    let mut v: Value = serde_json::from_slice(&app.checkpoint().unwrap()).unwrap();
    assert_eq!(v["version"], 3);
    v["version"] = json!(4);
    v["history"]["issued"] = json!([]);
    v["history"]["receipts"] = json!([[1, 21, 4, null], [2, 22, 3, 23]]);
    let restore = |v: &Value| Replica::restore(&serde_json::to_vec(v).unwrap());
    let mut good = restore(&v).unwrap();
    assert_eq!(
        position(&apply(&mut good, 23, json!("Info"))),
        [2, 2, 0, 0, 1, 3]
    );
    apply(&mut good, 24, json!({"Ack":{"token":a["reply"]}}));
    assert_eq!(
        position(&apply(&mut good, 24, json!("Info"))),
        [2, 2, 2, 2, 0, 3]
    );
    for (index, field, value) in [
        (0, 0, 0),
        (0, 0, 2),
        (1, 0, 1),
        (1, 0, 3),
        (1, 1, 20),
        (1, 2, 4),
        (1, 3, 24),
        (0, 3, 23),
    ] {
        let mut invalid = v.clone();
        invalid["history"]["receipts"][index as usize][field as usize] = json!(value);
        assert!(restore(&invalid).is_err(), "{index}/{field}/{value}");
    }
    v["version"] = json!(3);
    assert!(restore(&v).is_err());
}

#[test]
fn retries_cannot_grow_the_exception_window_without_bound() {
    let mut app = setup();
    apply(&mut app, 20, json!({"Create":{"config":create_config()}}));
    let wait = 30_000_000_000;
    let start = 30;
    for i in 0..=4096u64 {
        let result = apply(&mut app, start + i * wait, json!("Pull"));
        assert!(result["reply"].as_str().unwrap().starts_with(&format!(
            "$JS.ACK.CASE.WORK.{}.1.{}.",
            i + 1,
            i + 1
        )));
    }
    let mut restored = Replica::restore(&app.checkpoint().unwrap()).unwrap();
    let now = start + 4097 * wait;
    let state = apply(&mut restored, now, json!("Info"));
    assert_eq!(position(&state), [4097, 1, 0, 0, 1, 4]);
    let checkpoint = restored.checkpoint().unwrap();
    let raw: Value = serde_json::from_slice(&checkpoint).unwrap();
    assert_eq!(raw["history"]["issued"].as_array().unwrap().len(), 4096);
    assert_eq!(raw["history"]["receipts"].as_array().unwrap().len(), 1);
    let err = restored.apply(now, &operation(json!("Pull"))).unwrap_err();
    assert_eq!(err["code"], 503);
    assert_eq!(restored.checkpoint().unwrap(), checkpoint);
}
