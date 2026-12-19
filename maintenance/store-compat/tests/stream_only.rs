// SPDX-License-Identifier: Apache-2.0
#![cfg(target_os = "linux")]

use highway::{HighwayHash, Key, PortableHash};
use nats_store_compat::{import_stream, Error, Limits, ReadOnlyFileStore, SequenceRange};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

include!("fixtures/stream_only.rs");

const STREAM: &str = "jetstream/$G/streams/CASE";

// Only construct new synthetic inputs. A mutation always happens in memory,
// before the test source is created.
fn fixture(
    root: &Path,
    files: &[(&str, &[u8])],
    mut prepare: impl FnMut(&str, &mut Vec<u8>),
) -> PathBuf {
    let stream = root.join(STREAM);
    fs::create_dir_all(stream.join("msgs")).unwrap();
    fs::create_dir(stream.join("obs")).unwrap();
    for (name, bytes) in files {
        let mut data = bytes.to_vec();
        prepare(name, &mut data);
        let file = stream.join(name);
        // New test inputs are read-only from the moment the setup handle closes.
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o400)
            .open(file)
            .unwrap()
            .write_all(&data)
            .unwrap();
    }
    stream
}

fn checksum(name: &str, bytes: &[u8]) -> [u8; 8] {
    let d = Sha256::digest(name);
    let mut key = [0; 4];
    for (word, chunk) in key.iter_mut().zip(d.chunks_exact(8)) {
        *word = u64::from_le_bytes(chunk.try_into().unwrap());
    }
    PortableHash::new(Key(key)).hash64(bytes).to_le_bytes()
}

fn seal_index(index: &mut [u8]) {
    let (part, sum) = index.split_at_mut(index.len() - 8);
    sum.copy_from_slice(&checksum("CASE", part));
}

#[test]
fn checked_in_go_streams_retain_exact_live_sequences() {
    for (files, expected) in [(MINIMAL, &[1, 2][..]), (HOLES, &[1, 3, 5][..])] {
        let tmp = tempfile::tempdir().unwrap();
        let dir = fixture(tmp.path(), files, |_, _| {});
        let got = import_stream(dir).unwrap();
        assert_eq!(
            got.messages.iter().map(|m| m.sequence).collect::<Vec<_>>(),
            expected
        );
        assert!(got.consumers.is_empty());
        let validated = ReadOnlyFileStore::open(tmp.path()).unwrap();
        assert_eq!(validated.into_stream(), got);
    }
}

#[test]
fn rejects_high_water_past_the_last_block_even_with_a_valid_checksum() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = fixture(tmp.path(), MINIMAL, |name, data| {
        if name == "msgs/index.db" {
            // Captured v4 header, counts, first sequence and its timestamp.
            assert_eq!(data[14], 2);
            data[14] = 3;
            seal_index(data);
        }
    });
    if let Ok(s) = import_stream(dir) {
        panic!(
            "accepted last sequence {} while the only block ends at 2",
            s.state.last_sequence
        );
    }
}

#[test]
fn rejects_live_tail_time_that_disagrees_with_the_record() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = fixture(tmp.path(), MINIMAL, |name, data| {
        if name == "msgs/index.db" {
            // First byte of the Go signed varint for LastTime. Changing a
            // low bit leaves its sign, width and all other fields intact.
            data[15] ^= 2;
            seal_index(data);
        }
    });
    if let Ok(s) = import_stream(dir) {
        panic!(
            "accepted last time {:?} for a live tail at {}",
            s.state.last_timestamp_nanoseconds,
            s.messages.last().unwrap().timestamp_nanoseconds
        );
    }
}

#[test]
fn reads_the_persistence_fixture_from_the_sd_root() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path(), MINIMAL, |_, _| {});
    let store = ReadOnlyFileStore::open(tmp.path()).unwrap();
    assert_eq!(store.name(), "CASE");
    assert_eq!(store.messages().len(), 2);
    let s = store.state();
    assert_eq!(
        (s.first_sequence, s.last_sequence, s.live_bytes),
        (1, 2, 86)
    );
    assert!(s.deleted_ranges.is_empty());
    for (seq, subject, body) in [
        (1, "events.a", b"one".as_slice()),
        (2, "events.b", b"\0\xff\r\ntwo"),
    ] {
        let m = store.get(seq).unwrap();
        assert_eq!((m.sequence, m.subject.as_str()), (seq, subject));
        assert_eq!(m.payload, body);
        assert!(m.headers.is_empty());
        assert_eq!(s.subject_counts[subject], 1);
    }
    assert_eq!(
        s.first_timestamp_nanoseconds,
        Some(1_797_558_279_622_985_845)
    );
    assert_eq!(
        s.last_timestamp_nanoseconds,
        Some(1_797_558_279_632_294_475)
    );
    for seq in [0, 3, u64::MAX] {
        assert!(store.get(seq).is_none());
    }
}

#[test]
fn gets_by_original_sequence_across_holes_and_a_deleted_tail() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path(), HOLES, |_, _| {});
    let store = ReadOnlyFileStore::open(tmp.path()).unwrap();
    let s = store.state();
    assert_eq!(
        (s.first_sequence, s.last_sequence, s.live_bytes),
        (1, 6, 177)
    );
    assert_eq!(
        s.last_timestamp_nanoseconds,
        Some(1_797_558_279_821_996_175)
    );
    assert_eq!(s.physical_erased_records, 1);
    assert_eq!(s.physical_tombstones, 3);
    assert_eq!(
        s.deleted_ranges,
        [2, 4, 6].map(|n| SequenceRange { first: n, last: n })
    );
    assert_eq!(
        store
            .messages()
            .iter()
            .map(|m| m.sequence)
            .collect::<Vec<_>>(),
        [1, 3, 5]
    );
    for seq in [0, 2, 4, 6, 7, u64::MAX] {
        assert!(store.get(seq).is_none());
    }
    let third = store.get(3).unwrap();
    assert_eq!(third.subject, "events.z");
    assert_eq!(
        third.headers,
        b"NATS/1.0\r\nX-Tag: fresh\r\nX-Tag: 2\r\n\r\n"
    );
    assert_eq!(third.payload, b"\x01body\r\n");
    assert_eq!(store.get(5).unwrap().payload, b"last retained");
}

#[test]
fn refuses_other_state_before_opening_the_first_stream() {
    for extra in [
        ".nats-r3",
        "jetstream-rust",
        "raft.full",
        "jetstream/_meta_",
        "jetstream/OTHER",
        "jetstream/$G/streams/OTHER",
        "jetstream/$G/streams/CASE/obs/C",
        "jetstream/$G/streams/CASE/msgs/2.blk",
        "jetstream/$G/streams/CASE/meta.key",
        "jetstream/$G/streams/CASE/msgs/1.key",
        "jetstream/$G/streams/CASE/msgs/index.db.tmp",
    ] {
        let tmp = tempfile::tempdir().unwrap();
        fixture(tmp.path(), MINIMAL, |_, _| {});
        let p = tmp.path().join(extra);
        if extra.ends_with("OTHER") || extra.ends_with("obs/C") {
            fs::create_dir(p).unwrap();
        } else {
            fs::write(p, []).unwrap();
        }
        assert!(
            ReadOnlyFileStore::open(tmp.path()).is_err(),
            "accepted {extra}"
        );
    }
}

#[test]
fn rejects_links_and_cannot_be_pointed_below_the_store_root() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let base = tmp.path().join("store");
    let stream = fixture(&base, MINIMAL, |_, _| {});
    for path in [stream, base.join("jetstream"), tmp.path().join("missing")] {
        assert!(ReadOnlyFileStore::open(path).is_err());
    }
    assert!(!tmp.path().join("missing").exists());
    let alias = tmp.path().join("alias");
    symlink(&base, &alias).unwrap();
    for path in [&alias, &alias.join(""), &alias.join(".")] {
        assert!(ReadOnlyFileStore::open(path).is_err());
    }
    assert!(ReadOnlyFileStore::open(base.join("../store")).is_err());
    fs::hard_link(
        base.join(STREAM).join("msgs/1.blk"),
        tmp.path().join("outside"),
    )
    .unwrap();
    assert!(ReadOnlyFileStore::open(base).is_err());
}

#[test]
fn respects_byte_and_record_limits_in_the_raw_path() {
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path(), HOLES, |_, _| {});
    let defaults = Limits::default();
    for limits in [
        Limits {
            max_records: 3,
            ..defaults
        }, // three live, more physical records
        Limits {
            max_input_bytes: 64,
            ..defaults
        },
        Limits {
            max_block_bytes: 32,
            ..defaults
        },
        Limits {
            max_blocks: 0,
            ..defaults
        },
    ] {
        assert!(matches!(
            ReadOnlyFileStore::open_with_limits(tmp.path(), limits),
            Err(Error::Limit(_))
        ));
    }
}

fn with_metadata(replace: impl FnOnce(&str) -> String) -> Result<ReadOnlyFileStore, Error> {
    let tmp = tempfile::tempdir().unwrap();
    let old = std::str::from_utf8(MINIMAL[0].1).unwrap();
    let json = replace(old);
    let sum = u64::from_be_bytes(checksum("CASE", json.as_bytes()));
    fixture(tmp.path(), MINIMAL, |path, data| match path {
        "meta.inf" => *data = json.as_bytes().to_vec(),
        "meta.sum" => *data = format!("{sum:016x}").into_bytes(),
        _ => {}
    });
    ReadOnlyFileStore::open(tmp.path())
}

#[test]
fn requires_metadata_objects_even_when_the_values_are_known() {
    assert!(with_metadata(str::to_owned).is_ok());
    let store = with_metadata(|s| s.replace(r#"{"_nats.req.level":"0"}"#, r#"["0"]"#));
    assert!(
        store.is_err(),
        "accepted metadata as a positional JSON array"
    );
}

#[test]
fn rejects_unsupported_or_ambiguous_config_even_with_a_valid_meta_sum() {
    for (before, after) in [
        (
            r#""storage":"file""#,
            r#""storage":"memory","storage":"file""#,
        ),
        (r#""name":"CASE""#, r#""name":"OTHER""#),
        (r#""num_replicas":1"#, r#""num_replicas":3"#),
        (r#""compression":"none""#, r#""compression":"s2""#),
        (r#""max_age":0"#, r#""max_age":1"#),
        (r#""max_bytes":-1"#, r#""max_bytes":85"#),
        (r#""allow_msg_ttl":false"#, r#""allow_msg_ttl":true"#),
        (r#""sealed":false"#, r#""sealed":true"#),
        (
            r#""consumer_limits":{}"#,
            r#""consumer_limits":{"inactive_threshold":1}"#,
        ),
        (r#""_nats.req.level":"0""#, r#""_nats.req.level":"1""#),
        ("2026-12-18", "2026-02-31"),
        (r#"events.\u003e"#, "orders.*"),
        (r#"events.\u003e"#, "events.>.x"),
        ("{", r#"{"unknown":true,"#),
        ("{", r#"{"mirror":{"name":"OTHER"},"#),
    ] {
        let result = with_metadata(|s| {
            assert!(s.contains(before));
            s.replacen(before, after, 1)
        });
        assert!(result.is_err(), "accepted {after}");
    }
    let view = with_metadata(|s| s.replace(r#"events.\u003e"#, "events.*")).unwrap();
    assert_eq!(view.messages().len(), 2);
}

#[test]
fn fails_closed_on_an_incomplete_directory_without_rebuilding_it() {
    for (missing, _) in MINIMAL {
        let tmp = tempfile::tempdir().unwrap();
        let files: Vec<_> = MINIMAL
            .iter()
            .copied()
            .filter(|(name, _)| name != missing)
            .collect();
        let dir = fixture(tmp.path(), &files, |_, _| {});
        assert!(
            ReadOnlyFileStore::open(tmp.path()).is_err(),
            "accepted missing {missing}"
        );
        assert!(!dir.join(missing).exists());
        for (name, expected) in files {
            assert_eq!(fs::read(dir.join(name)).unwrap(), expected);
        }
    }
}

#[test]
fn rejects_bad_content_and_stale_trailers_without_repair() {
    for file in ["meta.inf", "meta.sum", "msgs/1.blk", "msgs/index.db"] {
        let tmp = tempfile::tempdir().unwrap();
        let mut bad = Vec::new();
        let dir = fixture(tmp.path(), MINIMAL, |name, data| {
            if name == file {
                *data.last_mut().unwrap() ^= 1;
                bad.clone_from(data);
            }
        });
        assert!(
            matches!(ReadOnlyFileStore::open(tmp.path()), Err(Error::Invalid(_))),
            "accepted {file}"
        );
        assert_eq!(fs::read(dir.join(file)).unwrap(), bad);
    }
    let tmp = tempfile::tempdir().unwrap();
    fixture(tmp.path(), MINIMAL, |name, bytes| {
        if name == "msgs/index.db" {
            let trailer = bytes.len() - 16;
            bytes[trailer] ^= 1;
            seal_index(bytes);
        }
    });
    assert!(matches!(
        ReadOnlyFileStore::open(tmp.path()),
        Err(Error::Invalid(
            "last block checksum disagrees with checkpoint; stale index"
        ))
    ));
}
