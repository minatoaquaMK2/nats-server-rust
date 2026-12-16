// SPDX-License-Identifier: Apache-2.0
#![cfg(target_os = "linux")]

use nats_store_compat::{
    export_go_stream, import_stream, import_stream_with_limits, Error, Limits, SequenceRange,
};
use std::fs;
use std::path::{Path, PathBuf};

include!("fixtures/data.rs");

fn fixture(base: &Path) -> PathBuf {
    let dir = base.join("DATA");
    for (path, bytes) in FIXTURES {
        let p = dir.join(path);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, bytes).unwrap();
    }
    dir
}
fn file_images(dir: &Path) -> Vec<Vec<u8>> {
    FIXTURES
        .iter()
        .map(|(path, _)| fs::read(dir.join(path)).unwrap())
        .collect()
}

#[test]
fn imports_go_bytes_and_unchanged_source() {
    let t = tempfile::tempdir().unwrap();
    let stream = fixture(t.path());
    let before = file_images(&stream);
    let got = import_stream(&stream).unwrap();
    assert_eq!(
        (
            got.state.first_sequence,
            got.state.last_sequence,
            got.state.live_bytes
        ),
        (1, 8, 283)
    );
    assert_eq!(
        got.state.deleted_ranges,
        [
            SequenceRange { first: 4, last: 5 },
            SequenceRange { first: 8, last: 8 }
        ]
    );
    assert_eq!(got.state.physical_tombstones, 3);
    assert_eq!(got.state.physical_erased_records, 1);
    assert_eq!(
        got.messages.iter().map(|m| m.sequence).collect::<Vec<_>>(),
        [1, 2, 3, 6, 7]
    );
    assert_eq!(
        got.messages[1].headers,
        b"NATS/1.0\r\nX-Tag: verification\r\nNats-Msg-Id: demo-two\r\n\r\n"
    );
    assert_eq!(got.messages[1].payload, [0, 1, 0xff, b'2']);
    let c = &got.consumers["reader"];
    assert_eq!(
        (
            c.ack_floor.stream,
            c.ack_floor.consumer,
            c.delivered.stream,
            c.delivered.consumer
        ),
        (1, 1, 3, 3)
    );
    assert_eq!(c.pending.keys().copied().collect::<Vec<_>>(), [2, 3]);
    assert_eq!(c.pending[&2].consumer_sequence, 2);
    assert_eq!(c.pending[&2].timestamp_nanoseconds % 1_000_000_000, 0);
    assert_eq!(file_images(&stream), before);
}

#[test]
fn cap_applies_to_reads_and_decoded_records() {
    let t = tempfile::tempdir().unwrap();
    let stream = fixture(t.path());
    let r = import_stream_with_limits(
        &stream,
        Limits {
            max_input_bytes: 64,
            ..Limits::default()
        },
    );
    assert!(matches!(r, Err(Error::Limit(_))));
    let r = import_stream_with_limits(
        &stream,
        Limits {
            max_records: 8,
            ..Limits::default()
        },
    );
    assert!(matches!(r, Err(Error::Limit(_))));
    let r = import_stream_with_limits(
        &stream,
        Limits {
            max_block_bytes: 256,
            ..Limits::default()
        },
    );
    assert!(matches!(r, Err(Error::Limit(_))));
}

#[test]
fn invalid_checksum_and_corrupt_consumer_leave_files_intact() {
    for (file, flip) in [("msgs/1.blk", true), ("obs/reader/o.dat", false)] {
        let t = tempfile::tempdir().unwrap();
        let stream = fixture(t.path());
        let path = stream.join(file);
        let mut data = fs::read(&path).unwrap();
        if flip {
            data[25] ^= 1;
        } else {
            data.pop();
        }
        fs::write(path, data).unwrap();
        let before = file_images(&stream);
        assert!(matches!(import_stream(&stream), Err(Error::Invalid(_))));
        assert_eq!(file_images(&stream), before);
    }
}

#[test]
fn symlinks_and_staged_files_fail() {
    use std::os::unix::fs::symlink;
    let t = tempfile::tempdir().unwrap();
    let stream = fixture(t.path());
    let real = t.path().join("other");
    fs::rename(stream.join("meta.inf"), &real).unwrap();
    symlink(real, stream.join("meta.inf")).unwrap();
    assert!(import_stream(&stream).is_err());
    let t = tempfile::tempdir().unwrap();
    let stream = fixture(t.path());
    fs::write(stream.join("meta.inf.new"), b"{}").unwrap();
    assert!(matches!(import_stream(&stream), Err(Error::Unsupported(_))));
}

#[test]
fn rebuilt_copy_retains_logic_and_cannot_replace_destination() {
    let t = tempfile::tempdir().unwrap();
    let stream = fixture(t.path());
    let s = import_stream(&stream).unwrap();
    // Create the actual output under a separate, owned staging parent.
    let t2 = tempfile::tempdir().unwrap();
    let d = t2.path().join("DATA");
    export_go_stream(&s, &d).unwrap();
    let r = import_stream(&d).unwrap();
    assert_eq!(s.messages, r.messages);
    assert_eq!(s.consumers, r.consumers);
    assert_eq!(s.state.deleted_ranges, r.state.deleted_ranges);
    assert_eq!(s.state.last_sequence, r.state.last_sequence);
    assert_eq!(
        s.state.last_timestamp_nanoseconds,
        r.state.last_timestamp_nanoseconds
    );
    let before = file_images(&d);
    assert!(export_go_stream(&s, &d).is_err());
    assert_eq!(file_images(&d), before);
}

#[test]
fn inconsistent_snapshot_is_not_committed() {
    let t = tempfile::tempdir().unwrap();
    let mut s = import_stream(fixture(t.path())).unwrap();
    s.state.last_sequence += 1;
    let t2 = tempfile::tempdir().unwrap();
    let d = t2.path().join("DATA");
    assert!(export_go_stream(&s, &d).is_err());
    assert!(!d.exists());
    assert_eq!(fs::read_dir(t2.path()).unwrap().count(), 0);
}
