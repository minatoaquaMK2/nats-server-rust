// SPDX-License-Identifier: Apache-2.0
use super::*;
use serde_json::json;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

fn choice(dir: &Path) -> String {
    format!(
        r#"jetstream {{ store_dir: "{}", rust_go_filestore: "create" }}"#,
        dir.display()
    )
}

fn parse(path: &Path, body: &str, flags: &[&str]) -> Result<Option<Config>, String> {
    fs::write(path, body).unwrap();
    let args = ["-c", path.to_str().unwrap()]
        .into_iter()
        .chain(flags.iter().copied())
        .map(str::to_owned);
    Config::parse_argv_with(args, |cfg, _, _| cfg.validate())
}

fn private() -> tempfile::TempDir {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap()
}

#[test]
fn new_go_store_checks_config_without_opening_and_commits_before_reply() {
    let lab = private();
    let conf = lab.path().join("server.conf");
    let root = lab.path().join("new");
    let body = choice(&root);
    assert!(parse(&conf, &body, &["-t"]).unwrap().is_none());
    assert!(!root.exists());
    let cfg = parse(&conf, &body, &[]).unwrap().unwrap();
    assert!(!root.exists());
    let mut js = JetStream::open(&cfg, "test").unwrap();
    let engine = js.engines.get_mut(crate::auth::DEFAULT_ACCOUNT).unwrap();
    let mut request = |subject: &str, body: &[u8]| -> Value {
        let result = engine.publish(subject, Some("reply"), b"", body);
        assert!(result.handled);
        assert_eq!(result.messages.len(), 1);
        serde_json::from_slice(&result.messages[0].payload).unwrap()
    };
    let reply = request(
        "$JS.API.STREAM.CREATE.CASE",
        br#"{"name":"CASE","subjects":["events.>"],"storage":"file"}"#,
    );
    assert_eq!(reply["did_create"], true, "{reply}");
    let stream = root.join("jetstream/$G/streams/CASE");
    assert!(stream.join("meta.sum").is_file());
    assert_eq!(
        request("events.a", b"one"),
        json!({"stream":"CASE","seq":1})
    );
    let blk = stream.join("msgs/1.blk");
    let first = fs::read(&blk).unwrap();
    assert_eq!(&first[30..first.len() - 8], b"one");
    assert_eq!(
        request("events.b", b"\0\xff\r\ntwo"),
        json!({"stream":"CASE","seq":2})
    );
    let two = fs::read(&blk).unwrap();
    assert!(two.starts_with(&first));
    assert_eq!(&two[first.len() + 30..two.len() - 8], b"\0\xff\r\ntwo");
    assert!(stream.join("msgs/index.db").is_file());
    assert_eq!(fs::read_dir(&root).unwrap().count(), 1);
    assert!(!root.join("jetstream-rust").exists());
    assert!(JetStream::open(&cfg, "second").is_err());
    js.close();
    assert_eq!(fs::read(&blk).unwrap(), two);
    assert!(JetStream::open(&cfg, "reopen").is_err());
    assert!(crate::storage_guard::open_standalone(&root).is_err());
    assert!(parse(&conf, &body, &["-t"]).unwrap().is_none());
    assert_eq!(fs::read(&blk).unwrap(), two);
}

#[test]
fn writer_must_be_explicit_unambiguous_and_standalone() {
    let lab = private();
    let conf = lab.path().join("server.conf");
    let root = lab.path().join("new");
    let body = choice(&root);
    let valid = parse(&conf, &body, &[]).unwrap().unwrap();
    let ordinary = parse(
        &conf,
        &format!("jetstream {{store_dir: \"{}\"}}", root.display()),
        &[],
    )
    .unwrap()
    .unwrap();
    assert!(!valid.reloadable(&ordinary));
    assert!(!ordinary.reloadable(&valid));
    fs::write(lab.path().join("base.conf"), "jetstream: enabled").unwrap();
    for invalid in [
        choice(Path::new("relative")),
        choice(Path::new("/")),
        choice(Path::new("/tmp/store/../store")),
        body.replace("\"create\"", "true"),
        body.replace("\"create\"", "\"auto\""),
        body.replace("store_dir", "store"),
        body.replace("store_dir", "enabled:false,store_dir"),
        body.replace(
            "store_dir",
            "rust_handoff_id:\"0123456789abcdef0123456789abcdef\",store_dir",
        ),
        body.replace("store_dir", "STORE_DIR:\"/tmp/other\",store_dir"),
        format!("store_dir:\"/tmp/other\"\n{body}"),
        format!("{body}\ninclude base.conf"),
        format!("include base.conf\n{body}"),
        format!("{body}\njetstream: true"),
        format!("{body}\nJetStream: false"),
        format!("{body}\naccounts: {{A: {{}}}}"),
    ] {
        assert!(parse(&conf, &invalid, &[]).is_err(), "accepted {invalid}");
    }
    for flags in [
        vec!["-js"],
        vec!["-sd", "/tmp/other"],
        vec!["--store_dir", "/tmp/other"],
    ] {
        assert!(parse(&conf, &body, &flags).is_err());
    }
    assert!(!root.exists());
}

#[path = "takeover_tests.rs"]
mod takeover;
