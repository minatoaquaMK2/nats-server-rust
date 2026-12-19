// SPDX-License-Identifier: Apache-2.0
use super::*;
use serde_json::{json, Value};
use std::os::unix::fs::{symlink, PermissionsExt};

const HEADER: &[u8] = b"NATS/1.0\r\nNats-Msg-Id: third\r\n\r\n";
fn publish(e: &mut Engine, subject: &str, headers: &[u8], body: &[u8]) -> Value {
    let r = e.publish(subject, Some("reply"), headers, body);
    assert!(r.handled);
    assert_eq!(r.messages.len(), 1);
    serde_json::from_slice(&r.messages[0].payload).unwrap()
}

fn staged() -> (tempfile::TempDir, Id) {
    let old = tempfile::tempdir().unwrap();
    let mut e = Engine::open(old.path()).unwrap();
    let created = publish(
        &mut e,
        "$JS.API.STREAM.CREATE.CASE",
        b"",
        br#"{"name":"CASE","subjects":["events.>"],"storage":"file"}"#,
    );
    assert!(created.get("error").is_none(), "{created}");
    for (i, body) in [b"one".as_slice(), b"\x00\xff\r\ntwo"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(publish(&mut e, "events.x", &[], body)["seq"], i + 1);
    }
    drop(e);
    let bytes = fs::read(old.path().join("rust-jetstream-v1/state.json")).unwrap();
    let root = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let id = create_staged(root.path(), &bytes).unwrap();
    assert!(create_staged(root.path(), &bytes).is_err());
    (root, id)
}

#[test]
fn bound_store_excludes_another_owner_and_does_not_recreate_missing_data() {
    let (root, id) = staged();
    let e = open(root.path(), id).unwrap();
    assert!(open(root.path(), id).is_err());
    assert!(locked_image(root.path(), id).is_err());
    drop(e);
    let snapshot = locked_image(root.path(), id).unwrap();
    assert!(open(root.path(), id).is_err());
    drop(snapshot);
    assert!(open(root.path(), Id(1)).is_err());
    let image = root.path().join(DIR).join(STATE);
    fs::remove_file(&image).unwrap();
    assert!(open(root.path(), id).is_err());
    assert!(!image.exists());
    let missing = root.path().join("missing");
    assert!(open(&missing, id).is_err());
    assert!(!missing.exists());
}

#[test]
fn refuse_corruption_replacement_aliases_and_mixed_stores() {
    let (other, other_id) = staged();
    for case in [
        "corrupt", "other", "receipt", "link", "hardlink", "ordinary", "go", "extra", "pending",
    ] {
        let (root, id) = staged();
        let dir = root.path().join(DIR);
        let state = dir.join(STATE);
        let replacement = other.path().join(DIR).join(STATE);
        match case {
            "corrupt" => {
                let mut bytes = fs::read(&state).unwrap();
                let at = bytes.windows(4).position(|p| p == b"b25l").unwrap();
                bytes[at] = b'Z'; // still well-formed JSON and base64
                fs::write(&state, bytes).unwrap();
            }
            "other" => {
                fs::copy(&replacement, &state).unwrap();
            }
            "receipt" => fs::write(root.path().join(RECEIPT), format!("{other_id}\n")).unwrap(),
            "link" => {
                fs::remove_file(&state).unwrap();
                symlink(&replacement, &state).unwrap();
            }
            "hardlink" => fs::hard_link(&state, root.path().join("alias")).unwrap(),
            "ordinary" => fs::create_dir(dir.parent().unwrap().join("rust-jetstream-v1")).unwrap(),
            "go" => fs::create_dir(root.path().join("jetstream")).unwrap(),
            "extra" => fs::write(dir.join("anything"), b"").unwrap(),
            "pending" => symlink(&replacement, dir.join("state.new")).unwrap(),
            _ => unreachable!(),
        }
        let before = fs::read(&state).unwrap();
        assert!(open(root.path(), id).is_err(), "accepted {case}");
        assert!(locked_image(root.path(), id).is_err());
        assert_eq!(fs::read(&state).unwrap(), before);
    }
}

#[test]
fn storage_failure_never_sends_a_positive_ack_or_advances_the_stream() {
    let (root, id) = staged();
    let mut e = open(root.path(), id).unwrap();
    let obstacle = root.path().join(DIR).join("state.new");
    fs::create_dir(&obstacle).unwrap();
    for _ in 0..2 {
        let ack = publish(&mut e, "events.x", HEADER, b"three");
        assert_eq!(ack["error"]["code"], 503);
        assert!(ack.get("seq").is_none());
        assert!(e.storage_error().is_some());
    }
    drop(e);
    fs::remove_dir(obstacle).unwrap();
    assert_eq!(open(root.path(), id).unwrap().state.streams["CASE"].seq, 2);
}

#[test]
fn crash_on_both_sides_of_the_durable_commit_then_retry_same_id() {
    // The child exits inside save(), without running any destructors.
    if let Ok(path) = std::env::var("TEST_HANDOFF_CHILD") {
        let id = std::env::var("TEST_HANDOFF_ID").unwrap().parse().unwrap();
        let mut e = open(Path::new(&path), id).unwrap();
        publish(&mut e, "events.x", HEADER, b"three");
        panic!("missed crash point");
    }
    for (code, committed) in [(81, false), (82, true)] {
        let (root, id) = staged();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                concat!(
                    module_path!(),
                    "::crash_on_both_sides_of_the_durable_commit_then_retry_same_id"
                )
                .split_once("::")
                .unwrap()
                .1,
            )
            .env("TEST_HANDOFF_CHILD", root.path())
            .env("TEST_HANDOFF_ID", id.to_string())
            .env("TEST_HANDOFF_EXIT", code.to_string())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        let mut recovered = open(root.path(), id).unwrap();
        assert_eq!(
            recovered.state.streams["CASE"].seq,
            if committed { 3 } else { 2 }
        );
        let ack = publish(&mut recovered, "events.x", HEADER, b"three");
        assert_eq!(ack["seq"], 3);
        assert_eq!(ack.get("duplicate").is_some(), committed);
        drop(recovered);
        let mut cold = open(root.path(), id).unwrap();
        assert_eq!(
            publish(&mut cold, "events.x", HEADER, b"three"),
            json!({"stream":"CASE","seq":3,"duplicate":true})
        );
        let s = &cold.state.streams["CASE"];
        assert_eq!(s.messages.len(), 3);
        assert_eq!(s.messages[&2].data, b"\x00\xff\r\ntwo");
        assert_eq!(s.messages[&3].data, b"three");
    }
}

#[test]
fn a_public_or_linked_target_is_not_accepted() {
    let (root, id) = staged();
    let t = tempfile::tempdir().unwrap();
    let alias = t.path().join("link");
    symlink(root.path(), &alias).unwrap();
    assert!(open(&alias, id).is_err());
    assert!(open(&alias.join("."), id).is_err());
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(open(root.path(), id).is_err());
}

#[test]
fn live_store_does_not_overwrite_an_alias_or_replaced_disk() {
    for change in ["temporary", "missing", "receipt", "modified", "replaced"] {
        let (root, id) = staged();
        let (other, _) = staged();
        let mut engine = open(root.path(), id).unwrap();
        let dir = root.path().join(DIR);
        let state = dir.join(STATE);
        let alternate = other.path().join(DIR).join(STATE);
        let before = fs::read(&alternate).unwrap();
        match change {
            "temporary" => symlink(&alternate, dir.join("state.new")).unwrap(),
            "missing" => fs::remove_file(&state).unwrap(),
            "receipt" => fs::remove_file(root.path().join(RECEIPT)).unwrap(),
            "modified" => fs::write(&state, b"damaged").unwrap(),
            "replaced" => {
                fs::rename(root.path(), other.path().join("detached")).unwrap();
                fs::create_dir_all(&dir).unwrap();
            }
            _ => unreachable!(),
        }
        let original = fs::read(&state).ok();
        let ack = publish(&mut engine, "events.x", HEADER, b"three");
        assert_eq!(ack["error"]["code"], 503, "accepted {change}: {ack}");
        assert!(ack.get("seq").is_none());
        assert_eq!(fs::read(&alternate).unwrap(), before);
        assert_eq!(fs::read(&state).ok(), original);
    }
}

#[test]
fn ordinary_engine_cannot_create_a_parallel_account_after_handoff() {
    let (root, _) = staged();
    let account = root.path().join("jetstream-rust/$G");
    if Engine::open(&account).is_ok() {
        panic!("ordinary engine created an empty account beside a bound store");
    }
    assert!(!account.join("rust-jetstream-v1").exists());
    assert!(Engine::open(root.path()).is_err());
    fs::remove_dir_all(account.join(NAMESPACE)).unwrap();
    assert!(Engine::open(&account).is_err());
    assert!(!account.join("rust-jetstream-v1").exists());
}
