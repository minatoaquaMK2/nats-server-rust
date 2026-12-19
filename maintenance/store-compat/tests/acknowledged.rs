// SPDX-License-Identifier: Apache-2.0
#![cfg(target_os = "linux")]
use highway::{HighwayHash, Key, PortableHash};
use nats_store_compat::{Limits, ReadOnlyFileStore};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;

include!("fixtures/stream_only.rs");

// Captured after double-ACK of CASE sequence 1, using the pinned Go server.
const META: &str = r#"{"Created":"2026-12-18T02:47:00.403717392Z","Name":"C","durable_name":"C","name":"C","deliver_policy":"all","ack_policy":"explicit","ack_wait":30000000000,"max_deliver":-1,"replay_policy":"instant","max_waiting":512,"max_ack_pending":1000,"num_replicas":0,"metadata":{"_nats.req.level":"0"}}"#;
const PROGRESS: &[u8] = &[22, 2, 1, 1, 1, 1, 0, 0];

fn checksum(bytes: &[u8]) -> String {
    let mut k = [0; 4];
    for (out, chunk) in k.iter_mut().zip(Sha256::digest(b"CASE/C").chunks_exact(8)) {
        *out = u64::from_le_bytes(chunk.try_into().unwrap());
    }
    let sum = PortableHash::new(Key(k)).hash64(bytes).to_le_bytes();
    format!("{:016x}", u64::from_be_bytes(sum))
}
fn disk(metadata: &str, checkpoint: Option<&[u8]>) -> tempfile::TempDir {
    disk_with_stream(MINIMAL, metadata, checkpoint)
}

fn disk_with_stream(
    files: &[(&str, &[u8])],
    metadata: &str,
    checkpoint: Option<&[u8]>,
) -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let stream = temp.path().join("jetstream/$G/streams/CASE");
    fs::create_dir_all(stream.join("msgs")).unwrap();
    for (p, bytes) in files {
        fs::write(stream.join(p), bytes).unwrap();
    }
    let obs = stream.join("obs/C");
    fs::create_dir_all(&obs).unwrap();
    fs::write(obs.join("meta.inf"), metadata).unwrap();
    fs::write(obs.join("meta.sum"), checksum(metadata.as_bytes())).unwrap();
    if let Some(bytes) = checkpoint {
        fs::write(obs.join("o.dat"), bytes).unwrap();
    }
    temp
}
fn accepts(path: &Path) -> bool {
    ReadOnlyFileStore::open_acknowledged(path, Limits::default(), "C", 1).is_ok()
}

#[test]
fn explicit_floor_matches_both_sequence_spaces() {
    assert_eq!(checksum(META.as_bytes()), "2774cd8c45b3df4e");
    let t = disk(META, Some(PROGRESS));
    let root = t.path();
    assert!(ReadOnlyFileStore::open(root).is_err());
    let read = |name, n| ReadOnlyFileStore::open_acknowledged(root, Limits::default(), name, n);
    for (name, seq) in [("C", 0), ("C", 2), ("C", 3), ("D", 1), ("../C", 1)] {
        assert!(read(name, seq).is_err());
    }
    let none = Limits {
        max_consumers: 0,
        ..Limits::default()
    };
    assert!(ReadOnlyFileStore::open_acknowledged(root, none, "C", 1).is_err());
    let stream = read("C", 1).unwrap().into_stream();
    assert_eq!(stream.messages[1].payload, b"\x00\xff\r\ntwo");
    let c = &stream.consumers["C"];
    assert_eq!(c.ack_floor, c.delivered);
    assert_eq!((c.ack_floor.consumer, c.ack_floor.stream), (1, 1));
    assert!(c.pending.is_empty() && c.redelivered.is_empty());
}

#[test]
fn missing_short_changed_or_trailing_progress_never_becomes_a_reset() {
    assert!(!accepts(disk(META, None).path()));
    for i in 0..PROGRESS.len() {
        assert!(!accepts(disk(META, Some(&PROGRESS[..i])).path()));
        for bit in 0..8 {
            let mut changed = PROGRESS.to_vec();
            changed[i] ^= 1 << bit;
            assert!(
                !accepts(disk(META, Some(&changed)).path()),
                "at byte {i} bit {bit}"
            );
        }
    }
    for bytes in [
        &[22, 2, 1, 1, 1, 1, 0, 0, 0][..],
        &[22, 2, 1, 1, 2, 2, 1, 0, 1, 1, 0, 0],
        &[22, 2, 1, 1, 2, 2, 0, 1, 1, 1],
        &[22, 2, 2, 2, 2, 2, 0, 0],
        &[22, 2, 129, 0, 1, 1, 1, 0, 0],
    ] {
        assert!(!accepts(disk(META, Some(bytes)).path()));
    }
}

#[test]
fn valid_checksum_does_not_admit_ambiguous_or_unsupported_durable_config() {
    for json in [
        META.replace("\"Name\":\"C\"", "\"Name\":\"D\""),
        META.replace("\"name\":\"C\"", "\"name\":\"D\",\"name\":\"C\""),
        META.replace(
            "\"ack_policy\":",
            "\"filter_subject\":\"events.a\",\"ack_policy\":",
        ),
        META.replace("\"explicit\"", "\"all\""),
        META.replace("30000000000", "30000000001"),
        META.replace("\"instant\"", "\"original\""),
        META.replace("1000", "1001"),
        META.replace("\"_nats.req.level\":\"0\"", "\"other\":\"0\""),
        META.replace("T02:47", "T99:47"),
    ] {
        assert!(!accepts(disk(&json, Some(PROGRESS)).path()), "{json}");
    }
}

#[test]
fn unrecognized_consumer_files_and_links_are_rejected() {
    for variant in ["extra", "alias", "second"] {
        let t = disk(META, Some(PROGRESS));
        let obs = t.path().join("jetstream/$G/streams/CASE/obs");
        let outside = tempfile::tempdir().unwrap();
        match variant {
            "extra" => fs::write(obs.join("C/meta.key"), b"encrypted").unwrap(),
            "alias" => fs::hard_link(obs.join("C/o.dat"), outside.path().join("alias")).unwrap(),
            _ => fs::create_dir(obs.join("D")).unwrap(),
        }
        assert!(!accepts(t.path()));
        assert_eq!(fs::read(obs.join("C/o.dat")).unwrap(), PROGRESS);
    }
}

#[test]
fn acknowledged_prefix_requires_all_prior_messages() {
    // Sequence 3 is live, sequence 2 was deleted. Matching counters alone
    // cannot establish the prefix required by the explicit adoption path.
    let disk = disk_with_stream(HOLES, META, Some(&[22, 2, 3, 3, 3, 3, 0, 0]));
    if ReadOnlyFileStore::open_acknowledged(disk.path(), Limits::default(), "C", 3).is_ok() {
        panic!("accepted ACK floor 3 across missing sequence 2");
    }
}
