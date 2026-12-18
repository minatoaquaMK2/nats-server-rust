// SPDX-License-Identifier: Apache-2.0
//! Admission and recovery invariants without a broker or network.
use super::*;
use std::{
    os::unix::fs::{symlink, PermissionsExt},
    sync::Barrier,
    time::Instant,
};

struct Deployment {
    root: tempfile::TempDir,
    home: PathBuf,
    ports: [SocketAddrV4; 3],
}

fn private_dir(path: &Path) {
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
}

impl Deployment {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        private_dir(&home);
        for name in ["A", "B", "C"] {
            private_dir(&root.path().join(name));
        }
        Self {
            root,
            home,
            ports: [40001, 40002, 40003].map(|p| SocketAddrV4::new(Ipv4Addr::LOCALHOST, p)),
        }
    }

    fn data(&self, name: &str) -> PathBuf {
        self.root.path().join(name).join("store")
    }

    fn inspect(&self, index: usize) -> io::Result<Plan> {
        let name = ["A", "B", "C"][index];
        Plan::inspect_default(
            &self.home,
            Scope::new("triple", self.ports)?,
            name,
            self.ports[index],
            &self.data(name),
        )
    }
}

#[test]
fn default_preflight_is_read_only_and_keys_survive_restart_without_sidecars() {
    let d = Deployment::new();
    let plan = d.inspect(0).unwrap();
    assert_eq!(fs::read_dir(&d.home).unwrap().count(), 0);
    assert!(!d.data("A").exists());
    let lease = plan.claim().unwrap();
    let key = lease.identity().public_key().to_string();
    let ns = lease.owner().namespace().to_string();
    assert!(!d.data("A").with_extension("r3.identity").exists());
    let catalog = d.home.join(".nats-r3").join(OWNER);
    let identity = d.data("A").join(".nats-r3").join(STORE);
    let saved = [catalog, identity].map(|p| (p.clone(), fs::read(&p).unwrap()));
    assert!(d.inspect(0).unwrap().claim().is_err());
    drop(lease);
    let next = d.inspect(0).unwrap().claim().unwrap();
    assert_eq!(key, next.identity().public_key());
    assert_eq!(ns, next.owner().namespace());
    for (path, bytes) in saved {
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o600);
        assert_eq!(
            fs::metadata(path.parent().unwrap()).unwrap().mode() & 0o7777,
            0o700
        );
    }
}

#[test]
fn concurrent_first_claims_share_one_namespace_and_distinct_private_keys() {
    let d = Deployment::new();
    let plans = [0, 1, 2].map(|i| d.inspect(i).unwrap());
    let start = Barrier::new(3);
    let leases = thread::scope(|tasks| {
        let handles = plans.each_ref().map(|plan| {
            tasks.spawn(|| {
                start.wait();
                let end = Instant::now() + Duration::from_secs(3);
                loop {
                    match plan.claim() {
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < end => {
                            thread::yield_now()
                        }
                        other => break other.unwrap(),
                    }
                }
            })
        });
        handles.map(|handle| handle.join().unwrap())
    });
    for i in 0..3 {
        assert_eq!(leases[i].owner().namespace(), leases[0].owner().namespace());
        for j in 0..i {
            assert_ne!(
                leases[i].identity().public_key(),
                leases[j].identity().public_key()
            );
            assert_ne!(
                leases[i].identity().store_id(),
                leases[j].identity().store_id()
            );
        }
    }
    let old = leases
        .each_ref()
        .map(|l| l.identity().public_key().to_string());
    drop(leases);
    for (i, key) in old.iter().enumerate() {
        assert_eq!(
            d.inspect(i)
                .unwrap()
                .claim()
                .unwrap()
                .identity()
                .public_key(),
            key
        );
    }
}

#[test]
fn untrusted_or_partial_installations_are_never_provisioned() {
    let d = Deployment::new();
    for mode in [0o755, 0o770, 0o777, 0o1777] {
        fs::set_permissions(&d.home, fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(d.inspect(0).is_ok(), mode == 0o755);
    }
    fs::set_permissions(&d.home, fs::Permissions::from_mode(0o700)).unwrap();
    for file in [".nats-r3", ".nats-r3.install", ".nats-r3.pending"] {
        let p = d.home.join(file);
        symlink("absent", &p).unwrap();
        assert!(d.inspect(0).is_err());
        assert!(p.is_symlink());
        fs::remove_file(&p).unwrap();
        private_dir(&p);
        assert!(d.inspect(0).is_err());
        assert_eq!(fs::read_dir(&p).unwrap().count(), 0);
        fs::remove_dir(&p).unwrap();
    }
    let data = d.data("A");
    for path in [data.with_extension("r3.identity"), data] {
        private_dir(&path);
        assert!(d.inspect(0).is_err());
        fs::remove_dir(path).unwrap();
    }
    let plan = d.inspect(0).unwrap();
    let saved = d.root.path().join("saved-home");
    fs::rename(&d.home, &saved).unwrap();
    symlink(saved, &d.home).unwrap();
    assert!(plan.claim().is_err());
    assert!(d.inspect(0).is_err());
    assert!(!d.data("A").exists());
    assert_eq!(fs::read_dir(&d.home).unwrap().count(), 0);
}

#[test]
fn missing_swapped_and_corrupted_history_cannot_reissue_or_reassign() {
    let d = Deployment::new();
    let key = d
        .inspect(0)
        .unwrap()
        .claim()
        .unwrap()
        .identity()
        .public_key()
        .to_string();
    let data = d.data("A");
    let owner = d.home.join(".nats-r3");
    let identity = data.join(".nats-r3");
    let saved = d.root.path().join("saved");
    for path in [&owner, &data, &identity] {
        let plan = d.inspect(0).unwrap();
        fs::rename(path, &saved).unwrap();
        assert!(d.inspect(0).is_err() && plan.claim().is_err());
        assert!(!path.exists());
        private_dir(path);
        assert!(d.inspect(0).is_err() && plan.claim().is_err());
        fs::remove_dir(path).unwrap();
        fs::rename(&saved, path).unwrap();
    }
    for file in [
        d.home.join(".nats-r3.install"),
        owner.join(OWNER),
        identity.join(STORE),
    ] {
        let plan = d.inspect(0).unwrap();
        let original = fs::read(&file).unwrap();
        fs::rename(&file, &saved).unwrap();
        assert!(d.inspect(0).is_err() && plan.claim().is_err());
        assert!(!file.exists());
        fs::rename(&saved, &file).unwrap();
        fs::write(&file, b"damaged").unwrap();
        assert!(d.inspect(0).is_err() && plan.claim().is_err());
        assert_eq!(fs::read(&file).unwrap(), b"damaged");
        fs::write(&file, original).unwrap();
    }
    let scope = Scope::new("triple", d.ports).unwrap();
    for (name, index, path) in [("B", 0, &data), ("A", 1, &data), ("A", 0, &d.data("B"))] {
        assert!(Plan::inspect_default(&d.home, scope.clone(), name, d.ports[index], path).is_err());
    }
    assert_eq!(
        d.inspect(0)
            .unwrap()
            .claim()
            .unwrap()
            .identity()
            .public_key(),
        key
    );
}

#[test]
fn a_lost_disk_is_still_reserved_when_every_seed_changes() {
    let d = Deployment::new();
    let data = d.data("A");
    drop(d.inspect(0).unwrap().claim().unwrap());
    fs::rename(&data, d.root.path().join("old-disk")).unwrap();
    let ports = d
        .ports
        .map(|addr| SocketAddrV4::new(*addr.ip(), addr.port() + 100));
    let scope = Scope::new("other", ports).unwrap();
    assert!(
        Plan::inspect_default(&d.home, scope.clone(), "X", ports[0], &data).is_err(),
        "changing all locators made a missing disk eligible for a new identity"
    );
    assert!(!data.exists());
    // A distinct path and disjoint locators can still form another group.
    let fresh = d.data("B");
    assert!(Plan::inspect_default(&d.home, scope, "X", ports[0], &fresh).is_ok());
}

#[test]
fn managed_catalog_cannot_be_reopened_as_an_explicit_deployment() {
    let d = Deployment::new();
    drop(d.inspect(0).unwrap().claim().unwrap());
    let bypass = Plan::inspect(
        &d.home.join(".nats-r3"),
        Scope::new("triple", d.ports).unwrap(),
        "B",
        d.ports[1],
        &d.data("B"),
    );
    assert!(
        bypass.is_err(),
        "an explicit claim could bypass the managed installation receipt"
    );
    assert!(d.inspect(1).is_ok());
}

#[test]
fn contenders_and_stale_plans_never_leave_unclaimed_directories() {
    let d = Deployment::new();
    let first = d.inspect(0).unwrap();
    let stale = d.inspect(0).unwrap();
    let other = d.inspect(1).unwrap();
    let home = LockedDir::exclusive(File::open(&d.home).unwrap()).unwrap();
    assert!(matches!(first.claim(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    assert_eq!(fs::read_dir(&d.home).unwrap().count(), 0);
    assert!(!d.data("A").exists());
    drop(home);
    let a = first.claim().unwrap();
    let key = a.identity().public_key().to_owned();
    drop(a);
    let catalog = LockedDir::exclusive(File::open(d.home.join(".nats-r3")).unwrap()).unwrap();
    assert!(matches!(other.claim(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    assert!(!d.data("B").exists());
    drop(catalog);
    assert!(
        stale.claim().is_err(),
        "a stale plan must not switch to recovery"
    );
    assert_eq!(
        key,
        d.inspect(0)
            .unwrap()
            .claim()
            .unwrap()
            .identity()
            .public_key()
    );
    drop(other.claim().unwrap());
    let c = d.inspect(2).unwrap();
    let lost = d.root.path().join("C");
    fs::rename(&lost, d.root.path().join("old-C")).unwrap();
    private_dir(&lost);
    assert!(c.claim().is_err());
    assert!(!d.data("C").exists());
}

#[test]
fn neither_known_receipts_nor_private_keys_can_be_aliased_or_made_public() {
    let d = Deployment::new();
    drop(d.inspect(0).unwrap().claim().unwrap());
    for file in [
        d.home.join(".nats-r3.install"),
        d.home.join(".nats-r3").join(OWNER),
        d.data("A").join(".nats-r3").join(STORE),
    ] {
        let alias = d.root.path().join("alias");
        fs::hard_link(&file, &alias).unwrap();
        assert!(d.inspect(0).is_err());
        fs::remove_file(&alias).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(d.inspect(0).is_err());
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
        fs::rename(&file, &alias).unwrap();
        symlink(&alias, &file).unwrap();
        assert!(d.inspect(0).is_err());
        fs::remove_file(&file).unwrap();
        fs::rename(alias, file).unwrap();
        assert!(d.inspect(0).is_ok());
    }
}

#[test]
fn partial_publication_is_never_promoted_even_with_a_valid_catalog() {
    let d = Deployment::new();
    let (home, dir) = Anchor::parent(&d.home).unwrap();
    let lock = LockedDir::exclusive(dir).unwrap();
    let owner = managed::install(&home, &lock).unwrap();
    let pending = d.home.join(".nats-r3.pending");
    // Same durable contents and inode as an exit just before RENAME_NOREPLACE.
    fs::rename(&owner.anchor.path, &pending).unwrap();
    lock.sync_all().unwrap();
    drop(lock);
    let saved = fs::read(pending.join(OWNER)).unwrap();
    assert!(d.inspect(0).is_err());
    assert!(!owner.anchor.path.exists());
    assert_eq!(saved, fs::read(pending.join(OWNER)).unwrap());
    assert!(!d.data("A").exists());
    fs::rename(pending, &owner.anchor.path).unwrap();
    assert!(d.inspect(0).is_ok());
}

#[test]
fn valid_checksum_with_incomplete_location_table_is_not_an_empty_catalog() {
    let d = Deployment::new();
    let lease = d.inspect(0).unwrap().claim().unwrap();
    let mut catalog = lease.owner().locked().unwrap();
    catalog.state.locations.as_mut().unwrap().clear();
    private::write(
        &catalog.root,
        OWNER,
        catalog.state.uid,
        &catalog.state,
        MAX_CATALOG,
        true,
    )
    .unwrap();
    drop(catalog);
    drop(lease);
    for i in 0..3 {
        assert!(d.inspect(i).is_err());
    }
    assert!(!d.data("B").exists());
}

#[test]
fn a_member_cannot_create_a_store_inside_another_members_disk_or_identity() {
    let d = Deployment::new();
    let stale = d.inspect(1).unwrap();
    let lease = d.inspect(0).unwrap().claim().unwrap();
    let data = d.data("A");
    for parent in [&data, &data.join(".nats-r3")] {
        let child = parent.join("nested");
        let nested = Plan::inspect_default(
            &d.home,
            Scope::new("triple", d.ports).unwrap(),
            "B",
            d.ports[1],
            &child,
        );
        assert!(
            nested.is_err(),
            "admitted a child of a reserved directory: {parent:?}"
        );
        assert!(!child.exists());
    }
    assert!(stale.claim().is_ok());
    drop(lease);
    assert!(d.inspect(0).is_ok());
}
