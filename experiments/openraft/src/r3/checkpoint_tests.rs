// SPDX-License-Identifier: Apache-2.0
//! Exercise the real image reader, including internally inconsistent but
//! independently checksummed generations. All files live in fresh tempdirs.
use super::*;
use openraft::entry::RaftEntry;

fn id(i: u64) -> Id {
    Id::new_term_index(u64::from(i > 0), i)
}

fn image() -> Image {
    let group = format!("{LOCAL}example");
    let nodes = (1..=3)
        .map(|i| (i, BasicNode::new(format!("127.0.0.1:700{i}"))))
        .collect();
    let members = membership(&nodes).unwrap();
    let meta = Meta {
        last_log_id: Some(id(2)),
        last_membership: members.clone(),
    };
    let data = encode(&group, &meta, &Replica::catalog()).unwrap();
    Image {
        voter: 1,
        group,
        vote: Some(Vote::new_committed(2, 2)),
        committed: Some(id(3)),
        entries: vec![
            Entry::new_membership(id(0), members.membership().clone()),
            Entry::new_blank(id(1)),
            Entry::new_blank(id(2)),
            Entry::new_blank(id(3)),
            Entry::new_blank(id(4)),
        ],
        cut: Some(Boundary {
            version: 2,
            through: id(2),
            purged: None,
            digest: format!("{:x}", Sha256::digest(&data)),
            bytes: Arc::new(data),
        }),
    }
}

fn frame(x: &Image) -> Vec<u8> {
    let mut body = serde_json::to_vec(x).unwrap();
    body.push(b'\n');
    body.extend_from_slice(&x.cut.as_ref().unwrap().bytes);
    [COMPACT.as_slice(), &Sha256::digest(&body)[..], &body].concat()
}

fn inspect(bytes: &[u8]) -> io::Result<Image> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(NAME);
    fs::write(&path, bytes).unwrap();
    let result = Image::initialized(dir.path(), 1, &format!("{LOCAL}example"));
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    result
}

#[test]
fn snapshot_cannot_disagree_with_still_retained_membership() {
    let mut x = image();
    let mut wrong = x.clone();
    if let openraft::EntryPayload::Membership(ref mut m) = wrong.entries[0].payload {
        *m = openraft::alias::MembershipOf::<Kind>::new_with_defaults(
            vec![[1, 2, 3].into_iter().collect()],
            [1, 2, 3],
        );
    }
    assert!(
        inspect(&frame(&wrong)).is_err(),
        "conflicting retained membership was ignored"
    );
    x.entries[0] = Entry::new_blank(id(0));
    assert!(inspect(&frame(&x)).is_err(), "missing original membership");
}

#[test]
fn corrupt_ambiguous_and_truncated_generations_never_fall_back_to_log_only() {
    let mut valid = image();
    let full = frame(&valid);
    assert_eq!(frame(&inspect(&full).unwrap()), full);
    for i in [0, 7, 8, 39, 40, full.len() - 1] {
        let mut damaged = full.clone();
        damaged[i] ^= 1;
        assert!(inspect(&damaged).is_err());
        assert!(inspect(&full[..i]).is_err());
    }
    valid.trim(id(2)).unwrap();
    assert_eq!(frame(&inspect(&frame(&valid)).unwrap()), frame(&valid));
    for fault in [
        "foreign",
        "applied",
        "purged",
        "no-vote",
        "no-commit",
        "term",
        "skip",
        "digest",
        "v2",
        "v1",
        "payload",
        "membership",
        "clock",
        "canonical",
    ] {
        let mut broken = valid.clone();
        let cut = broken.cut.as_mut().unwrap();
        match fault {
            "foreign" => broken.group.push('!'),
            "applied" => cut.through = id(3),
            "purged" => cut.purged = Some(Id::new_term_index(2, 2)),
            "no-vote" => broken.vote = None,
            "no-commit" => broken.committed = None,
            "term" => broken.committed = Some(Id::new_term_index(2, 3)),
            "skip" => {
                broken.entries.remove(0);
            }
            "digest" => cut.digest.push('0'),
            "v2" => cut.version = 3,
            "payload" => cut.bytes = Arc::new(Vec::new()),
            _ => {
                let mut catalog: Catalog = serde_json::from_slice(&cut.bytes).unwrap();
                match fault {
                    "v1" => catalog.version = 2,
                    "membership" => catalog.meta.last_membership = Membership::default(),
                    "clock" => catalog.state = catalog.state.replace("\"clock\":0", "\"clock\":-1"),
                    "canonical" => catalog.state.push('\n'),
                    _ => unreachable!(),
                }
                let payload = serde_json::to_vec(&catalog).unwrap();
                assert_ne!(&payload, &*cut.bytes);
                cut.digest = format!("{:x}", Sha256::digest(&payload));
                cut.bytes = Arc::new(payload);
            }
        }
        assert!(inspect(&frame(&broken)).is_err(), "{fault}");
    }
}

#[test]
fn purging_never_admits_a_term_zero_non_genesis_position() {
    let mut x = image();
    x.trim(id(1)).unwrap();
    x.cut.as_mut().unwrap().purged = Some(Id::new_term_index(0, 1));
    assert!(
        inspect(&frame(&x)).is_err(),
        "term-zero interior boundary was accepted"
    );
}
#[test]
fn the_persisted_vote_must_cover_the_exact_committed_suffix_of_the_same_roster() {
    let mut x = image();
    x.trim(id(2)).unwrap();
    let later = Id::new_term_index(3, 3);
    x.entries[0] = Entry::new_blank(later);
    x.entries[1] = Entry::new_blank(Id::new_term_index(3, 4));
    x.committed = Some(later);
    assert!(
        inspect(&frame(&x)).is_err(),
        "vote predates committed suffix"
    );
    x.vote = Some(Vote::new_committed(3, 4));
    assert!(
        inspect(&frame(&x)).is_err(),
        "vote belongs to a different roster"
    );
    x.vote = Some(Vote::new(4, 2));
    assert_eq!(frame(&inspect(&frame(&x)).unwrap()), frame(&x));
}
#[cfg(all(target_os = "linux", feature = "local-enrollment"))]
#[test]
fn private_snapshots_require_exact_deployment_digest() {
    let group = format!("full-v1:private-v3:{}", "a1".repeat(32));
    let nodes = (1..=3)
        .map(|i| (i, BasicNode::new(format!("10.77.0.{i}:6222"))))
        .collect();
    let meta = Meta {
        last_log_id: Some(id(2)),
        last_membership: membership(&nodes).unwrap(),
    };
    let data = encode(&group, &meta, &Replica::catalog()).unwrap();
    assert_eq!(decode(&group, &data).unwrap().0, meta);
    assert!(decode(&group.replace("a1", "b2"), &data).is_err());
    for invalid in [
        "full-v1:native-v2:legacy",
        "full-v1:private-v3:",
        "full-v1:private-v3:bad",
    ] {
        let wrong = encode(invalid, &meta, &Replica::catalog()).unwrap();
        assert!(decode(invalid, &wrong).is_err());
    }
}
