// SPDX-License-Identifier: Apache-2.0
//! Catalog tests use opaque checksummed bodies. The actual Raft decoder
//! separately enforces exact committed/applied IDs and membership.
use super::*;
use crate::pinned::{Deployment, Plan};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

fn write(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn parts<'a>(data: &'a [u8], digest: &'a [u8; 32]) -> [&'a [u8]; 4] {
    [b"NR3SNAP2", digest, &data[..1], &data[1..]]
}

struct Fixture {
    temp: tempfile::TempDir,
    store: PathBuf,
    active: PathBuf,
    key: KeyPair,
}
impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let store = temp.path().join("store");
        fs::create_dir(&store).unwrap();
        for path in [temp.path(), store.as_path()] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let key = KeyPair::new_server();
        for name in ["cfg", "cfg.r3.json"] {
            write(&temp.path().join(name), b"fixture");
        }
        write(
            &temp.path().join("cfg.r3.seed"),
            key.seed().unwrap().as_bytes(),
        );
        write(
            &temp.path().join("cfg.r3.seed.init"),
            format!("{}\n", key.public_key()).as_bytes(),
        );
        let active = store.join(ACTIVE);
        let f = Self {
            temp,
            store,
            active,
            key,
        };
        let _lease = f.plan().unwrap().claim().unwrap();
        write(
            &f.active,
            &parts(b"published", &Sha256::digest(b"published").into()).concat(),
        );
        f
    }
    fn plan(&self) -> io::Result<Plan> {
        Deployment::inspect(&self.temp.path().join("cfg"), &self.store)?
            .bind(&self.key.public_key(), "opaque-test-group")
    }
    fn interrupt(&self, data: &[u8]) -> PathBuf {
        let lease = self.plan().unwrap().claim().unwrap();
        let dir = lease.directory();
        let next = anonymous(dir).unwrap().expect("O_TMPFILE test filesystem");
        let name = stage(
            dir,
            &self.key,
            next,
            parts(data, &Sha256::digest(data).into()),
        )
        .unwrap();
        // Simulate death after linkat but before renameat. Release all handles.
        self.store.join(name)
    }
}

#[test]
fn authenticated_unpublished_update_preserves_the_original_voter() {
    let f = Fixture::new();
    let before = fs::read(&f.active).unwrap();
    let pending = f.interrupt(b"not yet committed");
    let staged = fs::read(&pending).unwrap();
    let plan = f
        .plan()
        .expect("verified unpublished update must leave the original disk restartable");
    assert!(!plan.fresh());
    assert_eq!(fs::read(&f.active).unwrap(), before);
    assert_eq!(fs::read(&pending).unwrap(), staged);
    let lease = plan.claim().unwrap();
    assert_eq!(fs::read(&f.active).unwrap(), before);
    assert_eq!(fs::read(&pending).unwrap(), staged);
    let data = b"next validated generation";
    let digest = Sha256::digest(data).into();
    let prepared = parts(data, &digest);
    assert!(lease
        .replace_image(&KeyPair::new_server(), prepared)
        .is_err());
    assert_eq!(fs::read(&pending).unwrap(), staged);
    let mut incomplete = prepared;
    incomplete[3] = &[];
    assert!(lease.replace_image(&f.key, incomplete).is_err());
    assert_eq!(fs::read(&pending).unwrap(), staged);
    assert_eq!(fs::read(&f.active).unwrap(), before);
    assert!(lease.replace_image(&f.key, prepared).unwrap());
    drop(lease);
    assert!(!pending.exists());
    assert_eq!(fs::read(&f.active).unwrap(), prepared.concat());
    assert!(!f.plan().unwrap().fresh());
}
#[test]
fn partial_writes_never_have_a_directory_entry() {
    let f = Fixture::new();
    let lease = f.plan().unwrap().claim().unwrap();
    let dir = lease.directory();
    let mut next = anonymous(dir).unwrap().unwrap();
    let before = fs::read(&f.active).unwrap();
    next.write_all(b"partial").unwrap();
    assert_eq!(next.metadata().unwrap().nlink(), 0);
    assert_eq!(fs::read_dir(&f.store).unwrap().count(), 2);
    assert_eq!(fs::read(&f.active).unwrap(), before);
    drop(next);
    drop(lease);
    assert_eq!(fs::read(&f.active).unwrap(), before);
    assert!(!f.plan().unwrap().fresh());
}

#[test]
fn a_receipt_is_bound_to_the_voter_and_both_original_inodes() {
    let f = Fixture::new();
    let name = f.interrupt(b"candidate");
    let dir = File::open(&f.store).unwrap();
    assert!(inspect(&dir, &KeyPair::new_server().public_key(), Some(".nats-r3")).is_err());
    for path in [&name, &f.active] {
        let original = f.temp.path().join("original");
        fs::rename(path, &original).unwrap();
        assert_eq!(f.plan().is_ok(), path == &name);
        fs::copy(&original, path).unwrap();
        assert!(f.plan().is_err(), "same bytes on a replacement inode");
        fs::rename(&original, path).unwrap();
        assert!(f.plan().is_ok());
        fs::hard_link(path, &original).unwrap();
        assert!(f.plan().is_err(), "extra link");
        fs::remove_file(&original).unwrap();
        assert!(f.plan().is_ok());
    }
}

#[test]
fn neither_incomplete_nor_ambiguous_files_can_be_discarded() {
    let f = Fixture::new();
    let name = f.interrupt(b"candidate");
    let lease = f.plan().unwrap().claim().unwrap();
    let data = b"next";
    let digest = Sha256::digest(data).into();
    let refuse = || {
        assert!(f.plan().is_err());
        assert!(lease.replace_image(&f.key, parts(data, &digest)).is_err());
    };
    for path in [&name, &f.active] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o640)).unwrap();
        refuse();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        let original = fs::read(path).unwrap();
        let mut corrupt = original.clone();
        *corrupt.last_mut().unwrap() ^= 1;
        for bad in [&corrupt[..], &original[..HEADER - 1]] {
            write(path, bad);
            refuse();
            assert_eq!(fs::read(path).unwrap(), bad);
        }
        write(path, &original);
        assert!(f.plan().is_ok());
    }
    let unknown = f.store.join(".tmpUnk123");
    write(&unknown, &fs::read(&f.active).unwrap());
    refuse();
    assert!(unknown.exists());
    fs::remove_file(unknown).unwrap();
    for other in [
        format!("{PREFIX}invalid"),
        format!("{PREFIX}{}", "0".repeat(128)),
    ] {
        let bad = f.store.join(other);
        fs::rename(&name, &bad).unwrap();
        refuse();
        fs::rename(bad, &name).unwrap();
    }
    drop(lease);
    let extra = f.interrupt(b"second candidate");
    assert!(f.plan().is_err());
    assert!(extra.exists() && name.exists());
}
