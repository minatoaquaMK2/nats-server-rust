// SPDX-License-Identifier: Apache-2.0
use super::*;
use std::sync::Barrier;
use std::thread;

include!("../../tests/fixtures/stream_only.rs");

fn fixture(root: &Path, files: &[(&str, &[u8])]) {
    let dir = root.join("jetstream/$G/streams/CASE");
    fs::create_dir_all(dir.join("msgs")).unwrap();
    fs::create_dir(dir.join("obs")).unwrap();
    for (name, body) in files {
        fs::write(dir.join(name), body).unwrap();
    }
}

#[test]
fn no_publication_on_failure_and_no_clobber_on_retry() {
    let parent = tempfile::tempdir().unwrap();
    let dest = parent.path().join("new");
    let result: Result<()> = stage(&dest, |tmp| {
        fs::write(tmp.join("partial"), b"partial")?;
        Err(bad("injected failure"))
    });
    assert!(result.is_err());
    assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 0);
    let source = parent.path().join("source");
    fixture(&source, MINIMAL);
    let id = handoff_copy(&source, &dest, None).unwrap();
    assert!(handoff_copy(&source, &dest, None).is_err());
    let image = handoff::locked_image(&dest, id).unwrap();
    let value: Value = serde_json::from_slice(image.bytes()).unwrap();
    let stream = &value["state"]["streams"]["CASE"];
    assert_eq!(stream["seq"], 2);
    assert_eq!(stream["messages"]["1"]["data"], "b25l");
    assert_eq!(stream["messages"]["2"]["data"], "AP8NCnR3bw==");
    assert!(stream["consumers"].as_object().unwrap().is_empty());
}

#[test]
fn incomplete_history_is_readable_but_never_adopted() {
    let parent = tempfile::tempdir().unwrap();
    let source = parent.path().join("source");
    fixture(&source, HOLES);
    let dest = parent.path().join("new");
    assert!(ReadOnlyFileStore::open(&source).is_ok());
    assert!(handoff_copy(&source, &dest, None).is_err());
    assert!(!dest.exists());
}

#[test]
fn competing_publications_have_exactly_one_winner() {
    let parent = tempfile::tempdir().unwrap();
    let dest = parent.path().join("new");
    let ready = Barrier::new(2);
    let winner = thread::scope(|scope| {
        let attempt = |n: u8| {
            stage(&dest, |tree| {
                fs::write(tree.join("owner"), [n])?;
                ready.wait();
                Ok(n)
            })
            .ok()
        };
        let first = scope.spawn(move || attempt(1));
        let second = attempt(2);
        let first = first.join().unwrap();
        first.xor(second).expect("exactly one writer")
    });
    assert_eq!(fs::read(dest.join("owner")).unwrap(), [winner]);
    assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 1);
}

#[test]
fn crash_before_or_after_publication_preserves_the_source_and_commit_boundary() {
    if let Some(parent) = std::env::var_os("TEST_PUBLICATION_PARENT") {
        let base = Path::new(&parent);
        handoff_copy(&base.join("source"), &base.join("target"), None).unwrap();
        panic!("missed publication exit point");
    }
    for (code, published) in [(83, false), (84, true)] {
        let parent = tempfile::tempdir().unwrap();
        let source = parent.path().join("source");
        let dest = parent.path().join("target");
        fixture(&source, MINIMAL);
        let checkpoint = ReadOnlyFileStore::open(&source).unwrap().into_stream();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "tests::crash_before_or_after_publication_preserves_the_source_and_commit_boundary",
            )
            .env("TEST_PUBLICATION_PARENT", parent.path())
            .env("TEST_PUBLICATION_EXIT", code.to_string())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(code));
        assert_eq!(dest.exists(), published);
        let id = if published {
            assert!(handoff_copy(&source, &dest, None).is_err());
            fs::read_to_string(dest.join(handoff::RECEIPT))
                .unwrap()
                .trim_end()
                .parse()
                .unwrap()
        } else {
            handoff_copy(&source, &dest, None).unwrap()
        };
        let lease = handoff::locked_image(&dest, id).unwrap();
        let image: Image = serde_json::from_slice(lease.bytes()).unwrap();
        assert_eq!(image.state.streams["CASE"].seq, 2);
        assert_eq!(
            ReadOnlyFileStore::open(&source).unwrap().into_stream(),
            checkpoint
        );
    }
}

pub(super) fn publication_exit(code: i32) {
    if std::env::var("TEST_PUBLICATION_EXIT").ok() == Some(code.to_string()) {
        std::process::exit(code);
    }
}

#[test]
fn handback_rechecks_the_current_stream_against_the_strict_go_profile() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("source");
    let bound = t.path().join("bound");
    let dest = t.path().join("returned");
    fixture(&src, MINIMAL);
    let id = handoff_copy(&src, &bound, None).unwrap();
    let mut e = handoff::open(&bound, id).unwrap();
    // Valid for general native streams, outside the bounded handoff profile.
    control(
        &mut e,
        "$JS.API.STREAM.UPDATE.CASE",
        &serde_json::json!({
            "name":"CASE", "subjects":["events.>"], "storage":"file", "allow_direct":true
        }),
    )
    .unwrap();
    drop(e);
    let original = handoff::locked_image(&bound, id).unwrap().bytes().to_vec();
    let image: Image = serde_json::from_slice(&original).unwrap();
    assert_eq!(image.state.streams["CASE"].config["allow_direct"], true);
    if handback(&bound, &dest, id).is_ok() {
        panic!("exported a stream outside the declared handoff profile");
    }
    assert!(!dest.exists());
    assert_eq!(handoff::locked_image(&bound, id).unwrap().bytes(), original);
}
