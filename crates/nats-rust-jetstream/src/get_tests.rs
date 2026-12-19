// SPDX-License-Identifier: Apache-2.0
//! Engine-level regression tests with deterministic stored timestamps.
use super::*;
use serde_json::json;

const GET: &str = "$JS.API.STREAM.MSG.GET.EVENTS";
const DIRECT: &str = "$JS.API.DIRECT.GET.EVENTS";
const H: &[u8] = b"NATS/1.0\r\nColor: violet\r\nColor: blue\r\n\r\n";
const AT: u64 = 1_700_000_000_000_000_000;

fn seeded() -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().unwrap();
    let mut e = Engine::open(dir.path()).unwrap();
    let cfg =
        json!({"name":"EVENTS","subjects":["events.>"],"storage":"memory","allow_direct":true});
    let mut s = Stream::new(config::stream("EVENTS", &cfg).unwrap(), AT);
    for (i, subject) in ["events.a", "events.b", "events.a"].into_iter().enumerate() {
        s.append(subject, H, &[0, 255, i as u8], AT + 2 * i as u64)
            .unwrap();
    }
    e.state.streams.insert("EVENTS".into(), s);
    (dir, e)
}

fn query(e: &mut Engine, path: &str, req: Value) -> Vec<Message> {
    let result = e.publish(path, Some("inbox"), &[], &serde_json::to_vec(&req).unwrap());
    assert!(result.handled && !result.messages.is_empty());
    assert!(result
        .messages
        .iter()
        .all(|m| m.subject == "inbox" && m.reply.is_none()));
    result.messages
}

fn get(e: &mut Engine, req: Value) -> Value {
    let out = query(e, GET, req);
    assert_eq!(out.len(), 1);
    serde_json::from_slice(&out[0].payload).unwrap()
}

#[test]
fn message_get_no_hdr_omits_only_the_wire_header() {
    let (_dir, mut e) = seeded();
    let before = e.state.streams["EVENTS"].clone();
    for selector in [
        json!({"seq":3}),
        json!({"last_by_subj":"events.a"}),
        json!({"seq":2,"next_by_subj":"events.a"}),
    ] {
        let original = get(&mut e, selector.clone());
        assert_eq!(original["message"]["seq"], 3);
        assert!(original["message"]["hdrs"].is_string());
        let mut req = selector;
        for value in [Value::Null, Value::Bool(false)] {
            req["no_hdr"] = value;
            assert_eq!(get(&mut e, req.clone()), original);
        }
        req["no_hdr"] = json!(true);
        let mut expected = original;
        expected["message"].as_object_mut().unwrap().remove("hdrs");
        assert_eq!(get(&mut e, req), expected);
    }
    assert_eq!(e.state.streams["EVENTS"], before);
}

#[test]
fn message_get_start_time_is_inclusive_and_composes_with_next_subject() {
    let (_dir, mut e) = seeded();
    let before = get(&mut e, json!({"seq":2}));
    for when in [
        timestamp(AT + 1),
        timestamp(AT + 2),
        "2023-11-15T06:13:20.000000002+08:00".to_owned(),
    ] {
        let req = json!({"start_time":when});
        assert_eq!(get(&mut e, req), before);
        let req = json!({"start_time":when,"next_by_subj":"events.a","no_hdr":true});
        let got = get(&mut e, req);
        assert_eq!(got["message"]["seq"], 3, "{got}");
        assert!(got["message"].get("hdrs").is_none());
    }
    e.state
        .streams
        .get_mut("EVENTS")
        .unwrap()
        .delete(&json!({"seq":2}))
        .unwrap();
    assert_eq!(
        get(&mut e, json!({"start_time":timestamp(AT+2)}))["message"]["seq"],
        3
    );
    assert_eq!(
        get(&mut e, json!({"start_time":timestamp(AT+5)}))["error"]["err_code"],
        10037
    );
}

#[test]
fn no_hdr_direct_preserves_payload_and_go_batch_terminator() {
    let (_dir, mut e) = seeded();
    for req in [
        json!({"seq":2,"no_hdr":true}),
        json!({"next_by_subj":"events.b","no_hdr":true}),
        json!({"start_time":timestamp(AT+2),"no_hdr":true}),
    ] {
        let out = query(&mut e, DIRECT, req);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].payload, [0, 255, 1], "{out:?}");
        assert!(out[0].headers.is_empty());
    }
    let out = query(
        &mut e,
        DIRECT,
        json!({"seq":1,"batch":3,"max_bytes":H.len()+8+3,"no_hdr":true}),
    );
    assert_eq!(out.len(), 2, "{out:?}");
    assert_eq!(out[0].payload, [0, 255, 0]);
    assert!(out[0].headers.is_empty());
    // v2.15.4 decrements the count only while building per-record headers.
    assert_eq!(
        out[1].headers,
        b"NATS/1.0 204 EOB\r\nNats-Num-Pending: 3\r\nNats-Last-Sequence: 1\r\n\r\n"
    );
    let multi = query(
        &mut e,
        DIRECT,
        json!({"multi_last":["events.a"],"no_hdr":true}),
    );
    assert_eq!(multi.len(), 2);
    assert!(multi[0]
        .headers
        .starts_with(H.strip_suffix(b"\r\n").unwrap()));
    assert_eq!(multi[0].payload, [0, 255, 2]);
}

#[test]
fn malformed_get_flags_never_fall_back_to_regular_delivery() {
    let (_dir, mut e) = seeded();
    for req in [
        json!({"no_hdr":"true","seq":1}),
        json!({"seq":1,"no_hdr":1}),
        json!({"start_time":"bad"}),
    ] {
        let bad = get(&mut e, req.clone());
        assert_eq!(bad["error"]["err_code"], 10025, "{bad}");
        let out = query(&mut e, DIRECT, req);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].headers, b"NATS/1.0 408 Malformed Request\r\n\r\n");
    }
    for req in [
        json!({"no_hdr":true}),
        json!({"seq":1,"start_time":timestamp(AT)}),
        json!({"last_by_subj":"events.a","start_time":timestamp(AT)}),
        json!({"seq":1,"batch":1}),
    ] {
        assert_eq!(get(&mut e, req)["error"]["err_code"], 10003);
    }
    assert_eq!(
        query(&mut e, DIRECT, json!({"no_hdr":true}))[0].headers,
        b"NATS/1.0 408 Empty Request\r\n\r\n"
    );
}
#[test]
fn no_headers_empty_payload_still_delivers_one_message() {
    let (_dir, mut e) = seeded();
    e.state
        .streams
        .get_mut("EVENTS")
        .unwrap()
        .append("events.empty", H, &[], AT + 6)
        .unwrap();
    let val = get(&mut e, json!({"seq":4,"no_hdr":true}));
    assert_eq!(
        val["message"],
        json!({"subject":"events.empty","time":timestamp(AT+6),"seq":4})
    );
    let bare = query(&mut e, DIRECT, json!({"seq":4,"no_hdr":true}));
    assert_eq!(bare.len(), 1);
    assert!(bare[0].headers.is_empty() && bare[0].payload.is_empty());
    let normal = query(&mut e, DIRECT, json!({"seq":4}));
    assert!(normal[0]
        .headers
        .starts_with(H.strip_suffix(b"\r\n").unwrap()));
}

#[test]
fn empty_direct_selectors_use_the_empty_request_status() {
    let (_dir, mut e) = seeded();
    for req in [
        json!({"seq":0,"no_hdr":true}),
        json!({"seq":null,"no_hdr":true}),
        json!({"start_time":null, "last_by_subj":"", "no_hdr":true}),
        json!({"next_by_subj":null,"no_hdr":true}),
        json!({"next_by_subj":"","batch":0,"seq":0}),
    ] {
        let out = query(&mut e, DIRECT, req.clone());
        assert_eq!(
            out[0].headers, b"NATS/1.0 408 Empty Request\r\n\r\n",
            "{req}"
        );
    }
}
