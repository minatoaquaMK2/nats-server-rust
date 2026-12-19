// SPDX-License-Identifier: Apache-2.0
use super::*;
use nats_store_compat::ReadOnlyFileStore;
use serde_json::{json, Value};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::sync::Barrier;
use std::thread;
use tempfile::TempDir;

const CREATE: &str = "$JS.API.STREAM.CREATE.CASE";
const BLOCK: &str = "jetstream/$G/streams/CASE/msgs/1.blk";
const ID: &[u8] = b"NATS/1.0\r\nNats-Msg-Id: one\r\nX-Tag: a\r\nX-Tag: b\r\n\r\n";

fn lab() -> TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

fn request(engine: &mut Engine, subject: &str, headers: &[u8], body: &[u8]) -> Value {
    let outcome = engine.publish(subject, Some("response"), headers, body);
    assert!(outcome.handled);
    assert_eq!(outcome.messages.len(), 1, "{outcome:?}");
    assert_eq!(outcome.messages[0].subject, "response");
    serde_json::from_slice(&outcome.messages[0].payload).unwrap()
}

fn api(engine: &mut Engine, subject: &str, data: Value) -> Value {
    request(engine, subject, &[], &serde_json::to_vec(&data).unwrap())
}

fn create(root: &Path) -> Engine {
    let mut engine = Engine::create_go_file_store(root).unwrap();
    let reply = api(
        &mut engine,
        CREATE,
        json!({"name":"CASE","subjects":["events.>"],"storage":"file"}),
    );
    assert_eq!(
        reply["did_create"],
        true,
        "{reply} {:?}",
        engine.storage_error()
    );
    engine
}

fn write(engine: &mut Engine, id: &[u8], body: &[u8], seq: u64) {
    let reply = request(engine, "events.a", id, body);
    assert_eq!(
        reply,
        json!({"stream":"CASE","seq":seq}),
        "{:?}",
        engine.storage_error()
    );
}

#[test]
fn checkpoints_are_the_only_authority_even_before_close() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = create(&root);
    let empty = ReadOnlyFileStore::open(&root).unwrap();
    assert_eq!(empty.state().last_sequence, 0);
    assert!(empty.messages().is_empty());
    write(&mut engine, ID, b"one", 1);
    let first = ReadOnlyFileStore::open(&root).unwrap();
    assert_eq!(first.get(1).unwrap().headers, ID);
    assert_eq!(first.get(1).unwrap().payload, b"one");
    let before = fingerprint(&root.join("jetstream")).unwrap();
    assert_eq!(
        request(&mut engine, "events.a", ID, b"retry"),
        json!({"stream":"CASE","seq":1,"duplicate":true})
    );
    assert_eq!(fingerprint(&root.join("jetstream")).unwrap(), before);
    let body = (0..=255).cycle().take(96_003).collect::<Vec<u8>>();
    write(&mut engine, &[], &body, 2);
    let latest = ReadOnlyFileStore::open(&root).unwrap();
    assert_eq!(latest.get(1), first.get(1));
    assert_eq!(latest.get(2).unwrap().payload, body);
    assert_eq!(latest.state().last_sequence, 2);
    assert_eq!(
        latest.state().live_bytes,
        fs::metadata(root.join(BLOCK)).unwrap().len()
    );
    assert_eq!(latest.state().subject_counts["events.a"], 2);
    let committed = fingerprint(&root.join("jetstream")).unwrap();
    drop(engine);
    assert_eq!(fingerprint(&root.join("jetstream")).unwrap(), committed);
}

#[test]
fn existing_foreign_native_or_empty_roots_are_never_claimed() {
    let lab = lab();
    let root = lab.path().join("root");
    fs::create_dir(&root).unwrap();
    assert!(Engine::create_go_file_store(&root).is_err());
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    let raw = root.join("untouched");
    fs::write(&raw, b"unknown").unwrap();
    assert!(Engine::create_go_file_store(&root).is_err());
    assert_eq!(fs::read(&raw).unwrap(), b"unknown");
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    let native = lab.path().join("native");
    let account = native.join("jetstream-rust/$G");
    let mut ordinary = Engine::open(&account).unwrap();
    assert_eq!(
        api(
            &mut ordinary,
            CREATE,
            json!({"name":"CASE","subjects":["events.>"],"storage":"file"})
        )["did_create"],
        true
    );
    write(&mut ordinary, &[], b"native", 1);
    drop(ordinary);
    let file = account.join("rust-jetstream-v1/state.json");
    let bytes = fs::read(&file).unwrap();
    assert!(Engine::create_go_file_store(&native).is_err());
    assert_eq!(fs::read(file).unwrap(), bytes);
    assert!(!native.join("jetstream").exists());
    let mut reopen = Engine::open(&account).unwrap();
    write(&mut reopen, &[], b"native two", 2);
}

#[test]
fn reject_traversal_links_and_non_private_parent_without_creating() {
    let lab = lab();
    let path = lab.path();
    symlink(path, path.join("link")).unwrap();
    symlink(path.join("missing"), path.join("dangling")).unwrap();
    for p in ["link/new", "dangling", "link/../new", "missing/child"] {
        assert!(Engine::create_go_file_store(path.join(p)).is_err());
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(Engine::create_go_file_store(path.join("new")).is_err());
    assert!(!path.join("new").exists());
    assert!(!path.join("missing").exists());
    assert!(path.join("dangling").is_symlink());
}

#[test]
fn concurrent_first_open_has_only_one_winner() {
    let lab = lab();
    let root = lab.path().join("new");
    let gate = Barrier::new(6);
    thread::scope(|scope| {
        let joins = (0..6)
            .map(|_| {
                scope.spawn(|| {
                    gate.wait();
                    Engine::create_go_file_store(&root).is_ok()
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            joins
                .into_iter()
                .filter_map(|j| j.join().unwrap().then_some(()))
                .count(),
            1
        );
    });
    assert_eq!(fs::read_dir(lab.path()).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    assert!(root.join("jetstream/$G/streams").is_dir());
}

#[test]
fn policy_errors_do_not_mutate_or_fault_the_store() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = create(&root);
    write(&mut engine, ID, b"first", 1);
    let before = fingerprint(&root.join("jetstream")).unwrap();
    for (subject, data) in [
        (
            "STREAM.CREATE.OTHER",
            json!({"name":"OTHER","subjects":["alt.>"],"storage":"file"}),
        ),
        (
            "STREAM.CREATE.CASE",
            json!({"name":"CASE","storage":"memory"}),
        ),
        ("STREAM.PURGE.CASE", json!({})),
        ("STREAM.DELETE.CASE", json!({})),
        (
            "STREAM.UPDATE.CASE",
            json!({"name":"CASE","subjects":["events.>"],"storage":"file","max_msgs":1}),
        ),
        ("STREAM.MSG.DELETE.CASE", json!({"seq":1})),
        ("STREAM.SNAPSHOT.CASE", json!({"deliver_subject":"chunk"})),
        (
            "STREAM.RESTORE.OTHER",
            json!({"config":{"name":"OTHER","storage":"file"},"state":{}}),
        ),
        (
            "CONSUMER.CREATE.CASE",
            json!({"stream_name":"CASE","config":{"ack_policy":"explicit"}}),
        ),
    ] {
        let reply = api(&mut engine, &format!("$JS.API.{subject}"), data);
        assert_eq!(reply["error"]["code"], 400, "{subject} {reply}");
        assert_eq!(fingerprint(&root.join("jetstream")).unwrap(), before);
    }
    for header in [
        &b"NATS/1.0\r\nNats-Msg-Id: one\r\nNats-Msg-Id: two\r\n\r\n"[..],
        b"NATS/1.0\r\nNats-TTL: 5s\r\n\r\n",
        b"NATS/1.0\r\nNats-Msg-Id: \r\n\r\n",
        b"broken",
    ] {
        assert!(request(&mut engine, "events.b", header, b"x")["error"].is_object());
    }
    let huge = vec![0; disk::CHECKPOINT_BYTES as usize];
    assert!(request(&mut engine, "events.a", &[], &huge)["error"].is_object());
    assert_eq!(fingerprint(&root.join("jetstream")).unwrap(), before);
    assert!(engine.storage_error().is_none());
    write(&mut engine, &[], b"second", 2);
}

#[test]
fn damage_or_replacement_suppresses_new_and_duplicate_acks_and_latches_failure() {
    for damage in [
        "delete", "corrupt", "replace", "extra", "link", "rename", "mode",
    ] {
        for duplicate in [false, true] {
            let lab = lab();
            let root = lab.path().join("new");
            let block = root.join(BLOCK);
            let mut engine = create(&root);
            write(&mut engine, ID, b"one", 1);
            let mut bytes = fs::read(&block).unwrap();
            match damage {
                "delete" => fs::remove_file(&block).unwrap(),
                "corrupt" => {
                    bytes[30] ^= 1;
                    fs::write(&block, &bytes).unwrap();
                }
                "replace" => {
                    fs::rename(&block, lab.path().join("old")).unwrap();
                    fs::write(&block, &bytes).unwrap();
                    fs::set_permissions(&block, fs::Permissions::from_mode(0o600)).unwrap();
                }
                "extra" => fs::write(root.join("foreign"), b"unknown").unwrap(),
                "link" => fs::hard_link(&block, lab.path().join("extra")).unwrap(),
                "rename" => fs::rename(&root, lab.path().join("old")).unwrap(),
                "mode" => fs::set_permissions(&block, fs::Permissions::from_mode(0o644)).unwrap(),
                _ => unreachable!(),
            }
            let original = fs::read(&block).ok();
            let result = request(
                &mut engine,
                "events.a",
                if duplicate { ID } else { &[] },
                b"next",
            );
            assert_eq!(
                result["error"]["err_code"], 10077,
                "{damage} {duplicate} {result}"
            );
            assert!(result.get("seq").is_none());
            assert!(engine.storage_error().is_some());
            assert_eq!(engine.state.streams["CASE"].seq, 1);
            assert_eq!(request(&mut engine, "events.a", &[], b"again"), result);
            assert_eq!(fs::read(block).ok(), original);
            if damage == "extra" {
                assert_eq!(fs::read(root.join("foreign")).unwrap(), b"unknown");
            }
        }
    }
}

const CONSUMER: &str = "$JS.API.CONSUMER.DURABLE.CREATE.CASE.C";
const NEXT: &str = "$JS.API.CONSUMER.MSG.NEXT.CASE.C";
const POSITION: &str = "jetstream/$G/streams/CASE/obs/C/o.dat";

fn durable(engine: &mut Engine) {
    let reply = api(
        engine,
        CONSUMER,
        json!({"stream_name":"CASE","config":{
        "durable_name":"C","ack_policy":"explicit","deliver_policy":"all"}}),
    );
    assert_eq!(reply["name"], "C", "{reply} {:?}", engine.storage_error());
}

fn position(root: &Path) -> disk::Consumer {
    disk::import_stream(root.join("jetstream/$G/streams/CASE"))
        .unwrap()
        .consumers
        .remove("C")
        .unwrap()
}

fn pull(engine: &mut Engine, body: &[u8]) -> String {
    let out = engine.publish(NEXT, Some("inbox"), &[], br#"{"batch":1,"no_wait":true}"#);
    assert_eq!(out.messages.len(), 1);
    let msg = &out.messages[0];
    assert_eq!(msg.payload, body, "{msg:?} {:?}", engine.storage_error());
    msg.reply.clone().unwrap()
}

fn settle(engine: &mut Engine, address: &str, data: &[u8]) {
    let out = engine.publish(address, Some("confirm"), &[], data);
    assert_eq!(out.messages.len(), 1);
    assert_eq!(out.messages[0].subject, "confirm");
    assert!(
        out.messages[0].payload.is_empty(),
        "{out:?} {:?}",
        engine.storage_error()
    );
}

#[test]
fn durable_pending_and_ack_floor_are_on_disk_before_return() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = create(&root);
    write(&mut engine, &[], b"first", 1);
    write(&mut engine, &[], b"second", 2);
    durable(&mut engine);
    assert_eq!(
        fs::read(root.join(POSITION)).unwrap(),
        [22, 2, 0, 0, 0, 0, 0, 0]
    );
    let address = pull(&mut engine, b"first");
    let state = position(&root);
    assert_eq!(
        state.delivered,
        disk::SequencePair {
            consumer: 1,
            stream: 1
        }
    );
    assert_eq!(state.ack_floor, disk::SequencePair::default());
    assert_eq!(state.pending[&1].consumer_sequence, 1);
    assert_eq!(state.pending[&1].timestamp_nanoseconds % 1_000_000_000, 0);
    assert!(state.pending[&1].timestamp_nanoseconds > 0);
    settle(&mut engine, &address, b"+ACK");
    assert_eq!(
        fs::read(root.join(POSITION)).unwrap(),
        [22, 2, 1, 1, 1, 1, 0, 0]
    );
    let frozen =
        ReadOnlyFileStore::open_acknowledged(&root, disk::Limits::default(), "C", 1).unwrap();
    assert_eq!(frozen.get(2).unwrap().payload, b"second");
    let address = pull(&mut engine, b"second");
    let state = position(&root);
    assert_eq!(state.pending[&2].consumer_sequence, 2);
    assert_eq!(
        state.ack_floor,
        disk::SequencePair {
            consumer: 1,
            stream: 1
        }
    );
    settle(&mut engine, &address, b"+ACK");
    assert_eq!(
        position(&root).ack_floor,
        disk::SequencePair {
            consumer: 2,
            stream: 2
        }
    );
}

#[test]
fn durable_retry_and_out_of_order_acks_keep_independent_sequence_counters() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = create(&root);
    durable(&mut engine);
    write(&mut engine, &[], b"first", 1);
    write(&mut engine, &[], b"second", 2);
    let one = pull(&mut engine, b"first");
    let two = pull(&mut engine, b"second");
    settle(&mut engine, &two, b"+ACK");
    let pending = position(&root);
    assert_eq!(pending.ack_floor, disk::SequencePair::default());
    assert_eq!(pending.pending.len(), 1);
    settle(&mut engine, &one, b"-NAK");
    let retry = pull(&mut engine, b"first");
    let retried = position(&root);
    assert_eq!(retried.redelivered[&1], 1);
    assert_eq!(retried.pending[&1].consumer_sequence, 1);
    assert_eq!(
        retried.delivered,
        disk::SequencePair {
            consumer: 3,
            stream: 2
        }
    );
    settle(&mut engine, &retry, b"+ACK");
    let state = position(&root);
    assert_eq!(state.ack_floor, retried.delivered);
    assert!(state.pending.is_empty() && state.redelivered.is_empty());
}

#[test]
fn durable_rejects_policy_changes_and_additional_consumers_without_side_effects() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = create(&root);
    durable(&mut engine);
    let before = fingerprint(&root.join("jetstream")).unwrap();
    for config in [
        json!({"durable_name":"C","ack_policy":"all"}),
        json!({"durable_name":"C","filter_subject":"events.a"}),
        json!({"durable_name":"C","ack_wait":1000000000}),
        json!({"durable_name":"C","deliver_subject":"delivery"}),
        json!({"durable_name":"C","mem_storage":true}),
        json!({"durable_name":"D","ack_policy":"explicit"}),
        json!({"ack_policy":"explicit"}),
    ] {
        let result = api(
            &mut engine,
            "$JS.API.CONSUMER.CREATE.CASE",
            json!({"stream_name":"CASE","config":config}),
        );
        assert!(result["error"].is_object(), "{result}");
    }
    for path in ["DELETE", "PAUSE"] {
        let result = api(
            &mut engine,
            &format!("$JS.API.CONSUMER.{path}.CASE.C"),
            json!({}),
        );
        assert!(result["error"].is_object());
    }
    assert_eq!(fingerprint(&root.join("jetstream")).unwrap(), before);
    assert!(engine.storage_error().is_none());
}

#[test]
fn durable_damage_suppresses_both_delivery_and_ack_confirmation() {
    for ack in [false, true] {
        let lab = lab();
        let root = lab.path().join("new");
        let mut engine = create(&root);
        write(&mut engine, &[], b"secret record", 1);
        durable(&mut engine);
        let address = if ack {
            pull(&mut engine, b"secret record")
        } else {
            NEXT.into()
        };
        let before = engine.state.files();
        fs::remove_file(root.join(POSITION)).unwrap();
        let result = request(&mut engine, &address, &[], if ack { b"+ACK" } else { b"1" });
        assert_eq!(
            result,
            json!({"error":{"code":503,"err_code":10077,"description":"JetStream store unavailable"}})
        );
        assert_eq!(engine.state.streams, before.streams);
        assert!(engine.storage_error().is_some());
        assert!(!root.join(POSITION).exists());
    }
}

#[test]
fn interrupted_state_without_live_name_is_never_opened_as_native() {
    let lab = lab();
    let root = lab.path().join("new");
    let stage = root.join("nats-write-pending-abcdef/$G/streams/CASE/msgs");
    fs::create_dir_all(&stage).unwrap();
    fs::write(stage.join("1.blk"), b"pending").unwrap();
    assert!(Engine::create_go_file_store(&root).is_err());
    assert!(Engine::open(&root).is_err());
    assert!(Engine::open(root.join("jetstream-rust/$G")).is_err());
    assert_eq!(fs::read(stage.join("1.blk")).unwrap(), b"pending");
    assert!(!root.join("rust-jetstream-v1").exists());
    assert!(!root.join("jetstream-rust").exists());
}

#[test]
fn invalid_first_request_cannot_enable_memory_or_an_unrepresentable_file_stream() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = Engine::create_go_file_store(&root).unwrap();
    let initial = fingerprint(&root.join("jetstream")).unwrap();
    for (key, value) in [
        ("storage", json!("memory")),
        ("subjects", json!(["events.>", "other"])),
        ("first_seq", json!(5)),
        ("retention", json!("workqueue")),
        ("max_msgs", json!(1)),
        ("max_age", json!(5_000_000)),
        ("no_ack", json!(true)),
        ("allow_msg_ttl", json!(true)),
        ("allow_direct", json!(true)),
        ("compression", json!("s2")),
        ("metadata", json!({"extra":"value"})),
    ] {
        let mut cfg = json!({"name":"CASE","subjects":["events.>"],"storage":"file"});
        cfg[key] = value;
        let response = api(&mut engine, CREATE, cfg);
        assert!(response["error"].is_object(), "{key} {response}");
        assert!(engine.state.streams.is_empty());
        assert!(engine.storage_error().is_none());
        assert_eq!(fingerprint(&root.join("jetstream")).unwrap(), initial);
    }
    let reply = api(
        &mut engine,
        CREATE,
        json!({"name":"CASE","subjects":["events.>"],"storage":"file"}),
    );
    assert_eq!(reply["did_create"], true);
}

#[test]
fn exact_block_limit_counts_header_length_prefix_and_preserves_duplicate_semantics() {
    let lab = lab();
    let root = lab.path().join("new");
    let mut engine = create(&root);
    write(&mut engine, ID, b"one", 1);
    let s = &engine.state.streams["CASE"];
    let subject = "events.b";
    let header = b"NATS/1.0\r\nX-Tag: b\r\n\r\n";
    let data = vec![0; (disk::CHECKPOINT_BYTES - s.bytes()) as usize];
    for h in [&[][..], header.as_slice()] {
        let n = data.len() - subject.len() - h.len() - if h.is_empty() { 30 } else { 34 };
        assert!(check_publish(s, subject, h, &data[..n]).is_ok());
        assert!(check_publish(s, subject, h, &data[..=n]).is_err());
    }
    assert!(check_publish(s, subject, ID, &data).is_ok());
    assert!(check_publish(s, &"s".repeat(65536), &[], &[]).is_err());
    for h in [
        &b"NATS/1.0\r\nnats-msg-id: one\r\n\r\n"[..],
        b"NATS/1.0\r\nNats-Msg-Id: one \r\n\r\n",
        b"NATS/1.0\r\nNats-Msg-Id: \xff\r\n\r\n",
    ] {
        assert!(check_publish(s, subject, h, b"x").is_err());
    }
}
#[test]
fn interrupted_sealing_removes_only_the_recognized_stage() {
    let lab = lab();
    let live = lab.path().join(LIVE);
    fs::DirBuilder::new().mode(0o700).create(&live).unwrap();
    layout(&live).unwrap();
    let active = fingerprint(&live).unwrap();
    assert!(takeover::discard_stage(&live, &active).is_err());
    let stage = staging(lab.path()).unwrap().keep();
    layout(&stage).unwrap();
    let expected = fingerprint(&stage).unwrap();
    let foreign = stage.join("unknown");
    fs::DirBuilder::new().mode(0o700).create(&foreign).unwrap();
    assert!(takeover::discard_stage(&stage, &expected).is_err());
    fs::remove_dir(&foreign).unwrap();
    let child = stage.join(STREAMS);
    let old = lab.path().join("held");
    fs::rename(&child, &old).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&child).unwrap();
    assert!(takeover::discard_stage(&stage, &expected).is_err());
    fs::remove_dir(&child).unwrap();
    fs::rename(&old, &child).unwrap();
    if fs::metadata(&child).unwrap().uid() != 0 {
        fs::set_permissions(&child, fs::Permissions::from_mode(0o500)).unwrap();
    }
    takeover::discard_stage(&stage, &expected).unwrap();
    assert!(!stage.exists());
    assert_eq!(fingerprint(&live).unwrap(), active);
}
