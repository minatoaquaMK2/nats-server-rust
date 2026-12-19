// SPDX-License-Identifier: Apache-2.0
//! Interruptions at the disk boundary and competing in-memory snapshots.
use super::*;
use crate::{native::compaction::Binding, Machine, Snapshot};
use openraft::{RaftLogReader, RaftSnapshotBuilder, StorageHelper};
use std::{
    fs,
    os::unix::net::UnixStream,
    path::PathBuf,
    sync::atomic::{AtomicU8, Ordering},
};

async fn capture(voter: &mut Prepared) -> Snapshot {
    voter
        .machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap()
}

async fn close(voter: Prepared) {
    voter.node.run();
    voter.node.try_shutdown().await.unwrap();
}

#[tokio::test]
async fn a_crash_after_selection_before_purge_reopens_without_double_apply() {
    let dir = tempfile::tempdir().unwrap();
    let (mut live, mut store) = staged_voter(dir.path(), 1, 1, &map().group).await;
    let message = Command::Publish {
        subject: "one.data".into(),
        headers: vec![],
        payload: vec![0, 254, 1],
    };
    store
        .append([app(2, message.clone())], IOFlushed::noop())
        .await
        .unwrap();
    store.save_committed(Some(id(2))).await.unwrap();
    live.machine
        .apply(futures_util::stream::iter([Ok((app(2, message), None))]))
        .await
        .unwrap();
    let snapshot = capture(&mut live).await;
    assert_eq!(
        store.get_log_state().await.unwrap().last_purged_log_id,
        None
    );
    close(live).await;
    drop(store);
    let file = dir.path().join("raft.full");
    let before = fs::read(&file).unwrap();
    let mut disk = durable::Store::open(dir.path(), 1, &map().group, false).unwrap();
    let mut reopened = build(map(), disk.clone(), false).await.unwrap();
    let state = reopened.machine.catalog_startup_evidence().await.unwrap();
    assert_eq!(state["streams"]["ONE"]["last_seq"], 1);
    let recovered = reopened
        .machine
        .get_current_snapshot()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.meta, snapshot.meta);
    assert_eq!(recovered.snapshot, snapshot.snapshot);
    assert_eq!(before, fs::read(&file).unwrap());
    disk.purge(id(2)).await.unwrap();
    assert!(disk.try_get_log_entries(..).await.unwrap().is_empty());
    close(reopened).await;
}

#[tokio::test]
async fn late_builder_and_equal_position_conflicts_never_displace_a_newer_selection() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let (mut sender, _) = staged_voter(a.path(), 1, 2, &map().group).await;
    let (mut receiver, mut log) = staged_voter(b.path(), 2, 1, &map().group).await;
    let mut early = receiver.machine.get_snapshot_builder().await;
    let one = capture(&mut receiver).await;
    let two = capture(&mut sender).await;
    receiver
        .machine
        .install_snapshot(&two.meta, two.snapshot.clone())
        .await
        .unwrap();
    let file = b.path().join("raft.full");
    let before = fs::read(&file).unwrap();
    let late = early.build_snapshot().await.unwrap();
    assert_eq!(late.meta, two.meta);
    assert_eq!(late.snapshot, two.snapshot);
    let altered = durable::checkpoint::encode(
        &map().group,
        &two.meta,
        &nats_rust_jetstream::replica::Replica::catalog(),
    )
    .unwrap();
    for (expected, bytes) in [
        (&one.meta, one.snapshot),
        (&one.meta, two.snapshot.clone()),
        (&two.meta, altered),
    ] {
        assert!(receiver
            .machine
            .install_snapshot(expected, bytes)
            .await
            .is_err());
        assert_eq!(log.read_committed().await.unwrap(), Some(id(2)));
        assert_eq!(before, fs::read(&file).unwrap());
        assert_eq!(capture(&mut receiver).await.snapshot, two.snapshot);
    }
    close(sender).await;
    close(receiver).await;
}

// The real writer hits a directory error before writing the temp file, or
// a real sync_all error after rename. Never replace the production fsync.
struct Interrupted {
    dir: PathBuf,
    owner: File,
    not_a_directory: File,
    fault: Arc<AtomicU8>,
}

impl durable::Directory for Interrupted {
    fn path(&self) -> io::Result<&Path> {
        if self.fault.load(Ordering::SeqCst) == 1 {
            return Err(io::Error::other("directory no longer available"));
        }
        Ok(&self.dir)
    }
    fn file(&self) -> &File {
        if self.fault.load(Ordering::SeqCst) == 2 {
            &self.not_a_directory
        } else {
            &self.owner
        }
    }
}

#[tokio::test]
async fn no_install_success_or_consumer_wakeup_when_commit_sync_is_uncertain() {
    use std::os::fd::OwnedFd;
    let a = tempfile::tempdir().unwrap();
    let (mut sender, _) = staged_voter(a.path(), 1, 2, &map().group).await;
    let snap = capture(&mut sender).await;
    for point in [1, 2] {
        let b = tempfile::tempdir().unwrap();
        let (prepared, original) = staged_voter(b.path(), 2, 1, &map().group).await;
        close(prepared).await;
        drop(original);
        let file = b.path().join("raft.full");
        let before = fs::read(&file).unwrap();
        let fault = Arc::new(AtomicU8::new(0));
        let bad: OwnedFd = UnixStream::pair().unwrap().0.into();
        let owner = Interrupted {
            dir: b.path().to_owned(),
            owner: File::open(b.path()).unwrap(),
            not_a_directory: File::from(bad),
            fault: fault.clone(),
        };
        let mut profile = map();
        profile.local = 2;
        let mut disk =
            durable::Store::open_locked(owner, 2, &profile.group, false, || Ok(())).unwrap();
        let mut machine = Machine::catalog();
        Binding::attach(&profile, &mut disk, &mut machine)
            .await
            .unwrap();
        StorageHelper::<Kind, _, _>::new(&mut disk, &mut machine)
            .with_id(2)
            .get_initial_state()
            .await
            .unwrap();
        let watch = machine.0.lock().await.subjects.subscribe();
        fault.store(point, Ordering::SeqCst);
        let error = machine
            .install_snapshot(&snap.meta, snap.snapshot.clone())
            .await
            .unwrap_err();
        if point == 1 {
            assert!(error.to_string().contains("directory no longer available"));
        } else {
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
        assert_eq!(machine.applied_state().await.unwrap().0, Some(id(1)));
        assert!(machine.get_current_snapshot().await.unwrap().is_none());
        assert!(!watch.has_changed().unwrap());
        assert!(!watch.borrow().matches("two.test"));
        assert!(disk.read_committed().await.is_err());
        fault.store(0, Ordering::SeqCst);
        assert!(disk.save_committed(Some(id(1))).await.is_err());
        drop(machine);
        drop(disk);
        assert_eq!(before == fs::read(&file).unwrap(), point == 1);
        let mut reopened = durable::Store::open(b.path(), 2, &profile.group, false).unwrap();
        let mut recovered = build(profile, reopened.clone(), false).await.unwrap();
        let expected = Some(id(point as u64));
        assert_eq!(reopened.read_committed().await.unwrap(), expected);
        assert_eq!(recovered.machine.applied_state().await.unwrap().0, expected);
        assert_eq!(
            recovered
                .client()
                .known_subjects()
                .await
                .borrow()
                .matches("two.test"),
            point == 2
        );
        close(recovered).await;
    }
    close(sender).await;
}
#[tokio::test]
async fn an_uncommitted_tail_cannot_expand_the_image_or_remove_committed_state() {
    let dir = tempfile::tempdir().unwrap();
    let (mut live, mut disk) = staged_voter(dir.path(), 1, 1, &map().group).await;
    let selected = capture(&mut live).await;
    disk.purge(id(1)).await.unwrap();
    close(live).await;
    let file = dir.path().join("raft.full");
    let stable = fs::read(&file).unwrap();
    let (tx, rx) = Kind::oneshot();
    // A single attempted append over the byte ceiling fails without
    // replacing the old generation or acknowledging a successful flush.
    let too_large = (2..=66).map(|n| {
        app(
            n,
            Command::Publish {
                subject: "one.data".into(),
                headers: vec![],
                payload: vec![255; 64 * 1024],
            },
        )
    });
    let error = disk
        .append(too_large, IOFlushed::signal(tx))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("capacity exceeded"));
    assert!(rx.await.unwrap().is_err());
    assert_eq!(fs::read(&file).unwrap(), stable);
    drop(disk);

    let mut log = durable::Store::open(dir.path(), 1, &map().group, false).unwrap();
    assert_eq!(
        log.selected().await.unwrap().unwrap().as_ref(),
        &selected.snapshot
    );
    let blanks = (2..4098).map(|n| EntryOf::<Kind>::new_blank(id(n)));
    log.append(blanks, IOFlushed::noop()).await.unwrap();
    let full = fs::read(&file).unwrap();
    let (tx, rx) = Kind::oneshot();
    let err = log
        .append(
            [EntryOf::<Kind>::new_blank(id(4098))],
            IOFlushed::signal(tx),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("full log capacity exceeded"));
    assert!(rx.await.unwrap().is_err());
    assert_eq!(fs::read(&file).unwrap(), full);
    assert_eq!(log.read_committed().await.unwrap(), Some(id(1)));
    assert_eq!(log.try_get_log_entries(..).await.unwrap().len(), 4096);
    assert!(log.purge(id(2)).await.is_err());
    log.truncate_after(Some(id(1))).await.unwrap();
    assert_eq!(fs::read(file).unwrap(), stable);
}

#[tokio::test]
async fn multi_stream_replay_uses_the_commit_watermark_for_delete_and_independent_ack() {
    use nats_rust_jetstream::replica::ConsumerOp;
    let dir = tempfile::tempdir().unwrap();
    let (mut live, mut log) = staged_voter(dir.path(), 1, 2, &map().group).await;
    let work = |stream: &str, op| Command::Consumer {
        stream: stream.into(),
        name: "WORK".into(),
        op,
    };
    let add = |name| {
        work(
            name,
            ConsumerOp::Create {
                config: json!({"durable_name":"WORK","ack_policy":"explicit","num_replicas":3}),
            },
        )
    };
    let put = |subject: &str| Command::Publish {
        subject: subject.into(),
        headers: vec![],
        payload: vec![1, 0, 255],
    };
    let operations = [
        app(3, add("ONE")),
        app(4, add("TWO")),
        app(5, put("one.a")),
        app(6, put("two.a")),
        app(7, work("ONE", ConsumerOp::Pull)),
        app(8, work("TWO", ConsumerOp::Pull)),
    ];
    log.append(operations.clone(), IOFlushed::noop())
        .await
        .unwrap();
    log.save_committed(Some(id(8))).await.unwrap();
    live.machine
        .apply(futures_util::stream::iter(
            operations.into_iter().map(|entry| Ok((entry, None))),
        ))
        .await
        .unwrap();
    let data = live.machine.catalog_startup_evidence().await.unwrap();
    for name in ["ONE", "TWO"] {
        assert_eq!(
            data["streams"][name]["consumers"]["WORK"]["num_ack_pending"], 1,
            "{name}"
        );
    }
    capture(&mut live).await;
    log.purge(id(8)).await.unwrap();
    let delete = app(
        9,
        serde_json::from_value(json!({"Delete":{"name":"ONE"}})).unwrap(),
    );
    let settle = app(
        10,
        work(
            "TWO",
            ConsumerOp::Ack {
                token: "$JS.ACK.TWO.WORK.1.1.1.6.0".into(),
            },
        ),
    );
    let (tx, rx) = Kind::oneshot();
    log.append([delete.clone(), settle], IOFlushed::signal(tx))
        .await
        .unwrap();
    rx.await.unwrap().unwrap();
    close(live).await;
    drop(log);
    for through in 8..=10 {
        let mut disk = durable::Store::open(dir.path(), 1, &map().group, false).unwrap();
        disk.save_committed(Some(id(through))).await.unwrap();
        let mut p = build(map(), disk.clone(), false).await.unwrap();
        let mut subjects = p.machine.0.lock().await.subjects.subscribe();
        assert_eq!(subjects.borrow_and_update().matches("one.a"), through == 8);
        assert!(subjects.borrow().matches("two.a"));
        let replay = p.machine.catalog_startup_evidence().await.unwrap();
        let streams = &replay["streams"];
        assert_eq!(streams.get("ONE").is_some(), through == 8);
        let progress = &streams["TWO"]["consumers"]["WORK"];
        assert_eq!(progress["delivered"], json!([1, 1]));
        assert_eq!(progress["num_ack_pending"], u64::from(through < 10));
        assert_eq!(
            progress["ack_floor"],
            if through == 10 {
                json!([1, 1])
            } else {
                json!([0, 0])
            }
        );
        if through == 8 {
            disk.save_committed(Some(id(9))).await.unwrap();
            p.machine
                .apply(futures_util::stream::iter([Ok((delete.clone(), None))]))
                .await
                .unwrap();
            assert!(subjects.has_changed().unwrap());
            assert!(!subjects.borrow().matches("one.a"));
            assert!(subjects.borrow().matches("two.a"));
        }
        close(p).await;
    }
}

#[tokio::test]
async fn dual_consumer_delete_requires_commit_after_a_two_cursor_snapshot() {
    use nats_rust_jetstream::replica::ConsumerOp;
    let dir = tempfile::tempdir().unwrap();
    let (mut live, mut log) = staged_voter(dir.path(), 1, 2, &map().group).await;
    let work = |key: &str, op| Command::Consumer {
        stream: "ONE".into(),
        name: key.into(),
        op,
    };
    let create = |key| {
        work(
            key,
            ConsumerOp::propose_create(
                json!({"durable_name":key,"ack_policy":"explicit","num_replicas":3}),
            ),
        )
    };
    let entries = [
        app(3, create("WORK")),
        app(4, create("AUDIT")),
        app(
            5,
            Command::Publish {
                subject: "one.a".into(),
                headers: vec![],
                payload: vec![255, 1],
            },
        ),
        app(6, work("WORK", ConsumerOp::Pull)),
        app(7, work("AUDIT", ConsumerOp::Pull)),
    ];
    log.append(entries.clone(), IOFlushed::noop())
        .await
        .unwrap();
    log.save_committed(Some(id(7))).await.unwrap();
    live.machine
        .apply(futures_util::stream::iter(
            entries.into_iter().map(|e| Ok((e, None))),
        ))
        .await
        .unwrap();
    let view = live.machine.catalog_startup_evidence().await.unwrap();
    for key in ["WORK", "AUDIT"] {
        assert_eq!(
            view["streams"]["ONE"]["consumers"][key]["num_ack_pending"], 1,
            "{key} must survive snapshot"
        );
    }
    capture(&mut live).await;
    log.purge(id(7)).await.unwrap();
    let del = app(
        8,
        work("WORK", serde_json::from_value(json!("Delete")).unwrap()),
    );
    let ack = app(
        9,
        work(
            "AUDIT",
            ConsumerOp::Ack {
                token: "$JS.ACK.ONE.AUDIT.1.1.1.5.0".into(),
            },
        ),
    );
    let (tx, rx) = Kind::oneshot();
    log.append(
        [del.clone(), ack, app(10, create("WORK"))],
        IOFlushed::signal(tx),
    )
    .await
    .unwrap();
    rx.await.unwrap().unwrap();
    close(live).await;
    drop(log);
    for through in 7..=10 {
        let mut disk = durable::Store::open(dir.path(), 1, &map().group, false).unwrap();
        disk.save_committed(Some(id(through))).await.unwrap();
        let mut p = build(map(), disk.clone(), false).await.unwrap();
        let view = p.machine.catalog_startup_evidence().await.unwrap();
        let cursors = &view["streams"]["ONE"]["consumers"];
        assert_eq!(view["applied"]["index"], through);
        assert_eq!(cursors["AUDIT"]["num_ack_pending"], u64::from(through < 9));
        let floor = u64::from(through >= 9);
        assert_eq!(cursors["AUDIT"]["ack_floor"], json!([floor, floor]));
        match through {
            7 => {
                assert_eq!(cursors["WORK"]["num_ack_pending"], 1);
                let mut watcher = p.machine.0.lock().await.subjects.subscribe();
                assert!(watcher.borrow_and_update().matches("one.a"));
                disk.save_committed(Some(id(8))).await.unwrap();
                p.machine
                    .apply(futures_util::stream::iter([Ok((del.clone(), None))]))
                    .await
                    .unwrap();
                assert!(
                    watcher.has_changed().unwrap(),
                    "delete must wake pending pulls"
                );
                assert!(watcher.borrow().matches("one.a"));
            }
            8 | 9 => assert!(cursors.get("WORK").is_none()),
            10 => {
                assert_eq!(cursors["WORK"]["delivered"], json!([0, 0]));
                assert_eq!(cursors["WORK"]["num_pending"], 1);
            }
            _ => unreachable!(),
        }
        close(p).await;
    }
}
