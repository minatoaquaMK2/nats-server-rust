// SPDX-License-Identifier: Apache-2.0
//! Broker-level tests. No sockets, subprocesses, real input disks or Go binary.
use super::*;
use sha2::{Digest, Sha256};
use std::os::unix::fs::MetadataExt;

fn op(engine: &mut Engine, subject: &str, headers: &[u8], body: &[u8]) -> Value {
    let response = engine.publish(subject, Some("r"), headers, body);
    assert!(response.handled);
    assert_eq!(response.messages.len(), 1);
    serde_json::from_slice(&response.messages[0].payload).unwrap()
}

const ID: &[u8] = b"NATS/1.0\r\nNats-Msg-Id: item\r\nX-Tag: a\r\nX-Tag: b\r\n\r\n";
const BLOCK: &str = "jetstream/$G/streams/CASE/msgs/1.blk";

fn source(root: &Path) {
    let mut writer = Engine::create_go_file_store(root).unwrap();
    let v = op(
        &mut writer,
        "$JS.API.STREAM.CREATE.CASE",
        b"",
        br#"{"name":"CASE","subjects":["events.>"],"storage":"file"}"#,
    );
    assert_eq!(v["did_create"], true, "{v}");
    assert_eq!(op(&mut writer, "events.a", ID, b"one")["seq"], 1);
    assert_eq!(op(&mut writer, "events.b", b"", b"\0\xff\r\ntwo")["seq"], 2);
}

fn permissions(path: &Path, protect: bool) {
    let dir = path.is_dir();
    let mode = if dir { 0o500 } else { 0o400 };
    fs::set_permissions(
        path,
        fs::Permissions::from_mode(mode | if protect { 0 } else { 0o200 }),
    )
    .unwrap();
    if dir {
        for entry in fs::read_dir(path).unwrap() {
            permissions(&entry.unwrap().path(), protect);
        }
    }
}

// Independent observation of a generated test fixture.
fn receipt(root: &Path) -> String {
    fn visit(path: &Path, rel: &Path, sum: &mut Sha256) {
        let m = fs::symlink_metadata(path).unwrap();
        let name = rel.as_os_str().as_encoded_bytes();
        sum.update((name.len() as u32).to_le_bytes());
        sum.update(name);
        sum.update(m.dev().to_le_bytes());
        sum.update(m.ino().to_le_bytes());
        if m.is_dir() {
            sum.update(b"D");
            let mut names = fs::read_dir(path)
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect::<Vec<_>>();
            names.sort();
            for item in names {
                visit(&path.join(&item), &rel.join(&item), sum);
            }
        } else {
            sum.update(b"F");
            sum.update(Sha256::digest(fs::read(path).unwrap()));
        }
    }
    let m = fs::metadata(root).unwrap();
    let mut sum = Sha256::new();
    sum.update(b"NATS-GO-TAKEOVER\x01");
    sum.update(m.dev().to_le_bytes());
    sum.update(m.ino().to_le_bytes());
    visit(&root.join("jetstream"), Path::new(""), &mut sum);
    format!("{:x}", sum.finalize())
}

fn configuration(root: &Path, sha: &str) -> String {
    choice(root).replace(
        "\"create\"",
        &format!(r#"{{ mode:"takeover", sha256:"{sha}" }}"#),
    )
}

#[test]
fn takeover_opens_without_conversion_and_persists_before_success() {
    let lab = private();
    let conf = lab.path().join("server.conf");
    let root = lab.path().join("store");
    source(&root);
    let block = root.join(BLOCK);
    let before = fs::read(&block).unwrap();
    let pin = receipt(&root);
    let body = configuration(&root, &pin);
    assert!(parse(&conf, &body, &["-t"]).unwrap().is_none());
    let cfg = parse(&conf, &body, &[]).unwrap().unwrap();
    assert!(JetStream::open(&cfg, "writable").is_err());
    permissions(&root.join("jetstream"), true);
    if fs::metadata(&root).unwrap().uid() == 0 {
        assert!(JetStream::open(&cfg, "privileged").is_err());
        permissions(&root.join("jetstream"), false);
        return;
    }
    let mut js = JetStream::open(&cfg, "reader").unwrap();
    assert_eq!(receipt(&root), pin);
    assert!(JetStream::open(&cfg, "second").is_err());
    let e = js.engines.get_mut(crate::auth::DEFAULT_ACCOUNT).unwrap();
    let v = op(e, "$JS.API.STREAM.INFO.CASE", b"", b"{}");
    assert_eq!(v["state"]["messages"], 2, "{v}");
    assert_eq!(v["state"]["first_seq"], 1);
    assert_eq!(v["state"]["last_seq"], 2);
    assert_eq!(
        op(e, "events.a", ID, b"retry"),
        json!({"stream":"CASE","seq":1,"duplicate":true})
    );
    assert_eq!(receipt(&root), pin);
    assert_eq!(
        op(e, "events.a", b"", b"three"),
        json!({"stream":"CASE","seq":3}),
        "{:?}",
        e.storage_error()
    );
    let written = fs::read(&block).unwrap();
    assert!(written.starts_with(&before));
    assert_eq!(&written[before.len() + 30..written.len() - 8], b"three");
    assert_eq!(fs::metadata(&block).unwrap().mode() & 0o7777, 0o400);
    assert_eq!(
        fs::metadata(root.join("jetstream")).unwrap().mode() & 0o7777,
        0o500
    );
    assert!(!root.join("jetstream-rust").exists());
    let after = receipt(&root);
    assert_ne!(pin, after);
    drop(js);
    assert!(JetStream::open(&cfg, "stale-pin").is_err());
    let next = parse(&conf, &configuration(&root, &after), &[])
        .unwrap()
        .unwrap();
    let mut js = JetStream::open(&next, "next").unwrap();
    let e = js.engines.get_mut(crate::auth::DEFAULT_ACCOUNT).unwrap();
    assert_eq!(
        op(e, "$JS.API.STREAM.INFO.CASE", b"", b"{}")["state"]["last_seq"],
        3
    );
    assert_eq!(receipt(&root), after);
    drop(js);
    permissions(&root.join("jetstream"), false);
}

#[test]
fn mode_change_does_not_revoke_existing_writable_file_descriptors() {
    let lab = private();
    let conf = lab.path().join("server.conf");
    let root = lab.path().join("store");
    source(&root);
    let writer = fs::OpenOptions::new()
        .write(true)
        .open(root.join(BLOCK))
        .unwrap();
    let pin = receipt(&root);
    permissions(&root.join("jetstream"), true);
    let cfg = parse(&conf, &configuration(&root, &pin), &[])
        .unwrap()
        .unwrap();
    assert!(JetStream::open(&cfg, "held-writer").is_err());
    assert_eq!(receipt(&root), pin);
    drop(writer);
    if fs::metadata(&root).unwrap().uid() != 0 {
        drop(JetStream::open(&cfg, "closed-writer").unwrap());
    }
    assert_eq!(receipt(&root), pin);
    permissions(&root.join("jetstream"), false);
}
const POSITION: &str = "jetstream/$G/streams/CASE/obs/C/o.dat";

fn pull(e: &mut Engine, body: &[u8]) -> String {
    let out = e.publish(
        "$JS.API.CONSUMER.MSG.NEXT.CASE.C",
        Some("inbox"),
        &[],
        br#"{"batch":1,"no_wait":true}"#,
    );
    assert_eq!(out.messages.len(), 1);
    let msg = &out.messages[0];
    assert_eq!(msg.payload, body, "{msg:?} {:?}", e.storage_error());
    msg.reply.clone().unwrap()
}

fn ack(e: &mut Engine, address: &str) {
    let reply = e.publish(address, Some("confirm"), &[], b"+ACK");
    assert_eq!(reply.messages.len(), 1);
    assert_eq!(reply.messages[0].subject, "confirm");
    assert!(reply.messages[0].payload.is_empty());
}

fn durable(root: &Path, name: &str, floor: u64) -> String {
    configuration(root, &receipt(root)).replace(
        "sha256:",
        &format!(r#"durable:"{name}", ack_floor:{floor}, sha256:"#),
    )
}

#[test]
fn takeover_pins_acknowledged_prefix_and_resumes_next_delivery() {
    let lab = private();
    let conf = lab.path().join("server.conf");
    let root = lab.path().join("store");
    let live = root.join("jetstream");
    source(&root);
    permissions(&live, true);
    let cfg = |body: String| parse(&conf, &body, &[]).unwrap().unwrap();
    let with_floor = cfg(durable(&root, "C", 1));
    if fs::metadata(&root).unwrap().uid() == 0 {
        assert!(JetStream::open(&with_floor, "privileged").is_err());
        permissions(&live, false);
        return;
    }
    assert!(JetStream::open(&with_floor, "missing").is_err());
    let mut js = JetStream::open(&cfg(configuration(&root, &receipt(&root))), "first").unwrap();
    let e = js.engines.get_mut(crate::auth::DEFAULT_ACCOUNT).unwrap();
    let v = op(
        e,
        "$JS.API.CONSUMER.DURABLE.CREATE.CASE.C",
        b"",
        br#"{"stream_name":"CASE","config":{"durable_name":"C","ack_policy":"explicit","deliver_policy":"all"}}"#,
    );
    assert_eq!(v["name"], "C", "{v}");
    let first = pull(e, b"one");
    ack(e, &first);
    drop(js);
    let before = receipt(&root);
    assert_eq!(
        fs::read(root.join(POSITION)).unwrap(),
        [22, 2, 1, 1, 1, 1, 0, 0]
    );
    for body in [
        configuration(&root, &before),
        durable(&root, "D", 1),
        durable(&root, "C", 2),
    ] {
        assert!(JetStream::open(&cfg(body), "wrong-position").is_err());
        assert_eq!(receipt(&root), before);
    }
    let mut js = JetStream::open(&cfg(durable(&root, "C", 1)), "second").unwrap();
    let e = js.engines.get_mut(crate::auth::DEFAULT_ACCOUNT).unwrap();
    let info = op(e, "$JS.API.CONSUMER.INFO.CASE.C", &[], b"{}");
    assert_eq!(info["ack_floor"]["stream_seq"], 1);
    assert_eq!(info["num_pending"], 1);
    assert_eq!(receipt(&root), before);
    let address = pull(e, b"\0\xff\r\ntwo");
    ack(e, &address);
    assert_eq!(
        fs::read(root.join(POSITION)).unwrap(),
        [22, 2, 2, 2, 2, 2, 0, 0]
    );
    assert_eq!(op(e, "events.c", &[], b"third")["seq"], 3);
    drop(js);
    let mut js = JetStream::open(&cfg(durable(&root, "C", 2)), "third").unwrap();
    let e = js.engines.get_mut(crate::auth::DEFAULT_ACCOUNT).unwrap();
    let _unacknowledged = pull(e, b"third");
    drop(js);
    let pending = receipt(&root);
    assert!(JetStream::open(&cfg(durable(&root, "C", 2)), "pending").is_err());
    assert_eq!(receipt(&root), pending);
    permissions(&live, false);
}
#[test]
fn takeover_config_requires_one_explicit_receipt_and_optional_complete_floor() {
    let lab = private();
    let root = lab.path().join("missing/store");
    let conf = lab.path().join("server.conf");
    let pin = "ab".repeat(32);
    let body = configuration(&root, &pin);
    let with = |fields: &str| body.replace("sha256:", &format!("{fields}, sha256:"));
    let valid = parse(&conf, &body, &[]).unwrap().unwrap();
    assert!(parse(&conf, &with("durable:\"C\", ack_floor:2"), &["-t"])
        .unwrap()
        .is_none());
    for other in [
        configuration(&root, &"cd".repeat(32)),
        with("durable:\"C\", ack_floor:1"),
        choice(&root),
    ] {
        let other = parse(&conf, &other, &[]).unwrap().unwrap();
        assert!(!valid.reloadable(&other));
        assert!(!other.reloadable(&valid));
    }
    for invalid in [
        body.replace("takeover", "auto"),
        body.replace(&pin, ""),
        body.replace(&pin, &pin.to_uppercase()),
        body.replace(&pin, &"00".repeat(32)),
        body.replace(&pin, &"b".repeat(63)),
        with("durable:\"C\""),
        with("ack_floor:1"),
        with("durable:\"A.B\", ack_floor:1"),
        with("durable:\"C\", ack_floor:0"),
        with("durable:\"C\", ack_floor:-1"),
        with("durable:\"C\", ack_floor:200001"),
        with("durable:\"C\", ack_floor:\"1\""),
        with("durable:\"C\", ack_floor:1, ack_floor:2"),
        with("mode:\"create\""),
        with("MODE:\"takeover\""),
        with("restore:true"),
        body.replace("store_dir:", "enabled:false, store_dir:"),
        body.replace(
            "store_dir:",
            "rust_handoff_id:\"0123456789abcdef0123456789abcdef\",store_dir:",
        ),
    ] {
        assert!(
            parse(&conf, &invalid, &["-t"]).is_err(),
            "accepted {invalid}"
        );
    }
    assert!(parse(&conf, &body, &["-sd", "/tmp/conflict"]).is_err());
    assert!(JetStream::open(&valid, "absent").is_err());
    assert!(!root.parent().unwrap().exists());
}

#[test]
fn fresh_digest_does_not_authorize_an_unknown_or_damaged_checkpoint() {
    let lab = private();
    let root = lab.path().join("store");
    let conf = lab.path().join("server.conf");
    source(&root);
    let live = root.join("jetstream");
    let block = root.join(BLOCK);
    let valid_pin = receipt(&root);
    let refuse = |case: &str, pin: &str| {
        let body = configuration(&root, pin);
        let cfg = parse(&conf, &body, &[]).unwrap().unwrap();
        let before = receipt(&root);
        assert!(JetStream::open(&cfg, case).is_err(), "accepted {case}");
        assert_eq!(receipt(&root), before);
        assert!(!root.join("jetstream-rust").exists());
    };
    for relative in [
        BLOCK,
        "jetstream/$G/streams/CASE/msgs/index.db",
        "jetstream/$G/streams/CASE/meta.sum",
    ] {
        let path = root.join(relative);
        let original = fs::read(&path).unwrap();
        let mut damaged = original.clone();
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(&path, &damaged).unwrap();
        permissions(&live, true);
        refuse(relative, &receipt(&root));
        permissions(&live, false);
        fs::write(path, original).unwrap();
    }
    let extra = live.join("unrecognized");
    fs::write(&extra, b"retain").unwrap();
    permissions(&live, true);
    refuse("unknown", &receipt(&root));
    permissions(&live, false);
    assert_eq!(fs::read(&extra).unwrap(), b"retain");
    fs::remove_file(extra).unwrap();
    let alias = lab.path().join("alias");
    fs::hard_link(&block, &alias).unwrap();
    permissions(&live, true);
    refuse("hardlink", &receipt(&root));
    fs::remove_file(&alias).unwrap();
    for name in [
        "nats-write-pending-old",
        ".nats-r3",
        "rust-jetstream-v1",
        "other",
    ] {
        let p = root.join(name);
        fs::create_dir(&p).unwrap();
        refuse(name, &valid_pin);
        fs::remove_dir(&p).unwrap();
    }
    permissions(&live, false);
    fs::rename(&block, &alias).unwrap();
    fs::copy(&alias, &block).unwrap();
    permissions(&live, true);
    assert_ne!(receipt(&root), valid_pin);
    refuse("replacement", &valid_pin);
    permissions(&live, false);
}

#[test]
fn loss_of_protection_fences_even_duplicate_puback_and_read_only_requests() {
    let lab = private();
    let root = lab.path().join("store");
    source(&root);
    let live = root.join("jetstream");
    let pin = receipt(&root);
    permissions(&live, true);
    let spec = nats_rust_jetstream::GoTakeover::new(&pin).unwrap();
    if fs::metadata(&root).unwrap().uid() == 0 {
        assert!(Engine::take_over_go_store(&root, &spec).is_err());
        permissions(&live, false);
        return;
    }
    let mut e = Engine::take_over_go_store(&root, &spec).unwrap();
    let block = root.join(BLOCK);
    fs::set_permissions(&block, fs::Permissions::from_mode(0o600)).unwrap();
    let rejected = op(&mut e, "events.a", ID, b"duplicate");
    assert_eq!(rejected["error"]["code"], 503, "{rejected}");
    assert!(rejected.get("seq").is_none());
    assert!(e.storage_error().is_some());
    permissions(&live, true);
    for (subject, body) in [
        ("events.a", b"more".as_slice()),
        ("$JS.API.STREAM.MSG.GET.CASE", br#"{"seq":1}"#),
    ] {
        let result = op(&mut e, subject, &[], body);
        assert_eq!(result["error"]["code"], 503, "{result}");
    }
    drop(e);
    assert_eq!(receipt(&root), pin);
    drop(Engine::take_over_go_store(&root, &spec).unwrap());
    permissions(&live, false);
}
