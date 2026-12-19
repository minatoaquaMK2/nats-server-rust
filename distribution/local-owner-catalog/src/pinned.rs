// SPDX-License-Identifier: Apache-2.0
//! Per-voter custody for a pre-provisioned roster. No shared catalog, key
//! generation, network enrollment or recovery by absence. The operator
//! issues a one-use permit only for a never-used, unique signing key.
use super::{
    private,
    private::{err, Anchor, LockedDir, Stamp},
};
use rustix::fs::{openat, unlinkat, AtFlags, Mode, OFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
};

const DISK: &str = ".nats-r3";
const IMAGE: &str = "raft.full";
const MAX_RECORD: usize = 16 * 1024;

fn file(dir: &File, name: &str, uid: u32) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let f = File::from(openat(dir, name, flags, Mode::empty())?);
    private::require_private(&f, uid)?;
    Ok(f)
}

fn read(dir: &File, name: &str, uid: u32, max: usize) -> io::Result<Vec<u8>> {
    let mut data = vec![];
    file(dir, name, uid)?
        .take((max + 1) as u64)
        .read_to_end(&mut data)?;
    if data.is_empty() || data.len() > max {
        return Err(err("empty or oversized private deployment file"));
    }
    Ok(data)
}

fn exists(dir: &File, name: &str, uid: u32) -> io::Result<bool> {
    match file(dir, name, uid) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Identity {
    version: u8,
    config: String,
    parent: Stamp,
    uid: u32,
    path: PathBuf,
    folder: Stamp,
    public: String,
    group: String,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Record {
    identity: Identity,
    nonce: String,
}

struct Layout {
    parent: Anchor,
    folder: Anchor,
    name: String,
    used: String,
    permit: String,
}

impl Layout {
    fn inputs(&self, dir: &File) -> io::Result<Inputs> {
        let uid = self.parent.uid;
        Ok(Inputs {
            config: Sha256::digest(read(dir, &self.name, uid, 1024 * 1024)?).into(),
            manifest: read(dir, &format!("{}.r3.json", self.name), uid, 16 * 1024)?,
            seed: read(dir, &format!("{}.r3.seed", self.name), uid, 256)?,
        })
    }

    fn check(
        &self,
        parent: &File,
        folder: &File,
        identity: &Identity,
    ) -> io::Result<Option<Record>> {
        let uid = self.parent.uid;
        if exists(parent, &self.used, uid)? {
            if exists(parent, &self.permit, uid)? {
                return Err(err("bootstrap permit remains for an already claimed voter"));
            }
            crate::publication::inspect(folder, &identity.public, Some(DISK))?;
            file(folder, IMAGE, uid)?;
            let doc: Record = private::read(parent, &self.used, uid, MAX_RECORD)?;
            if doc.identity != *identity || doc != private::read(folder, DISK, uid, MAX_RECORD)? {
                return Err(err("voter, disk or roster changed"));
            }
            Ok(Some(doc))
        } else {
            private::only_entry(folder, None)?;
            let ticket = read(parent, &self.permit, uid, 128)?;
            if ticket != format!("{}\n", identity.public).as_bytes() {
                return Err(err("missing or mismatched first-start permit"));
            }
            Ok(None)
        }
    }
}

#[derive(PartialEq, Eq)]
struct Inputs {
    config: [u8; 32],
    manifest: Vec<u8>,
    seed: Vec<u8>,
}

/// Read-only preflight. All identity inputs come from the same trusted
/// directory. The serving invocation checks them again under the lease.
pub struct Deployment {
    layout: Layout,
    inputs: Inputs,
}

impl Deployment {
    pub fn inspect(config: &Path, store: &Path) -> io::Result<Self> {
        let name = config
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| err("missing config name"))?;
        let (parent, file) =
            Anchor::capture(config.parent().ok_or_else(|| err("no config parent"))?)?;
        let (folder, _) = Anchor::capture(store)?;
        if config.as_os_str() != parent.path.join(name).as_os_str()
            || store.as_os_str() != folder.path.as_os_str()
            || parent.path.starts_with(store)
            || parent.stamp == folder.stamp
            || parent.uid != folder.uid
        {
            return Err(err("ambiguous private deployment paths"));
        }
        let layout = Layout {
            parent,
            folder,
            name: name.to_string(),
            used: format!("{name}.r3.seed.used"),
            permit: format!("{name}.r3.seed.init"),
        };
        let inputs = layout.inputs(&file)?;
        Ok(Self { layout, inputs })
    }

    pub fn manifest(&self) -> &[u8] {
        &self.inputs.manifest
    }

    pub fn seed(&self) -> io::Result<&str> {
        std::str::from_utf8(&self.inputs.seed).map_err(|_| err("non-UTF-8 signing seed"))
    }

    /// Only the deployment parser knows which public key and group were authenticated.
    pub fn bind(self, public: &str, group: &str) -> io::Result<Plan> {
        let l = &self.layout;
        let identity = Identity {
            version: 3,
            config: l.name.clone(),
            parent: l.parent.stamp,
            uid: l.parent.uid,
            path: l.folder.path.clone(),
            folder: l.folder.stamp,
            public: public.to_owned(),
            group: group.to_owned(),
        };
        let prior = l.check(&l.parent.open()?, &l.folder.open()?, &identity)?;
        Ok(Plan {
            deployment: self,
            identity,
            prior,
        })
    }
}

pub struct Plan {
    deployment: Deployment,
    identity: Identity,
    prior: Option<Record>,
}

impl Plan {
    pub fn fresh(&self) -> bool {
        self.prior.is_none()
    }

    /// Marker first, then retire the permit and seal the disk. No rollback
    /// on ambiguous I/O. Every incomplete combination fails on reinspection.
    pub fn claim(self) -> io::Result<Lease> {
        let l = self.deployment.layout;
        let parent = LockedDir::exclusive(l.parent.open()?)?;
        let folder = LockedDir::exclusive(l.folder.open()?)?;
        if l.inputs(&parent)? != self.deployment.inputs
            || l.check(&parent, &folder, &self.identity)? != self.prior
        {
            return Err(err("deployment changed since inspection"));
        }
        let uid = l.parent.uid;
        let record = if let Some(record) = self.prior {
            record
        } else {
            let record = Record {
                identity: self.identity,
                nonce: private::random_id()?,
            };
            private::write(&parent, &l.used, uid, &record, MAX_RECORD, false)?;
            unlinkat(&*parent, l.permit.as_str(), AtFlags::empty())?;
            parent.sync_all()?;
            private::write(&folder, DISK, uid, &record, MAX_RECORD, false)?;
            record
        };
        Ok(Lease {
            layout: l,
            parent,
            folder,
            record,
        })
    }
}

/// Keep both locks alive through commits and delayed disk I/O.
pub struct Lease {
    layout: Layout,
    parent: LockedDir,
    folder: LockedDir,
    record: Record,
}

impl Lease {
    pub fn path(&self) -> io::Result<&Path> {
        let l = &self.layout;
        l.parent.open()?;
        l.folder.open()?;
        let uid = l.parent.uid;
        if self.record != private::read(&self.parent, &l.used, uid, MAX_RECORD)?
            || self.record != private::read(&self.folder, DISK, uid, MAX_RECORD)?
            || exists(&self.parent, &l.permit, uid)?
        {
            return Err(err("claimed deployment lost its disk or identity"));
        }
        Ok(&l.folder.path)
    }

    pub fn directory(&self) -> &File {
        &self.folder
    }

    /// Replace the existing image while both owner locks remain held.
    pub fn replace_image(&self, key: &nkeys::KeyPair, parts: [&[u8]; 4]) -> io::Result<bool> {
        if key.public_key() != self.record.identity.public {
            return Err(err("incorrect voter key for disk update"));
        }
        crate::publication::replace(&self.folder, key, Some(DISK), parts)
    }

    pub fn check_fresh(&self) -> io::Result<()> {
        private::only_entry(&self.folder, Some(DISK))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };
    fn write(path: &Path, data: &[u8]) {
        fs::write(path, data).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    fn setup() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("store")).unwrap();
        for path in [dir.path().to_owned(), dir.path().join("store")] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        for name in ["cfg", "cfg.r3.json", "cfg.r3.seed"] {
            write(&dir.path().join(name), b"test-only");
        }
        write(&dir.path().join("cfg.r3.seed.init"), b"member-A\n");
        dir
    }
    fn plan(dir: &Path) -> io::Result<Plan> {
        Deployment::inspect(&dir.join("cfg"), &dir.join("store"))?.bind("member-A", "group")
    }
    fn use_once(dir: &Path) {
        let lease = plan(dir).unwrap().claim().unwrap();
        lease.check_fresh().unwrap();
        write(
            &dir.join("store/raft.full"),
            b"image checked independently by raft",
        );
        assert!(lease.check_fresh().is_err());
        assert!(!dir.join("cfg.r3.seed.init").exists());
        let current = plan(dir).unwrap();
        assert!(!current.fresh());
        assert!(matches!(current.claim(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    }

    #[test]
    fn concurrent_plans_consume_exactly_one_permit_and_lock_both_directories() {
        let dir = setup();
        let path = dir.path();
        let stale = plan(path).unwrap();
        assert!(stale.fresh());
        assert!(!path.join("cfg.r3.seed.used").exists());
        assert_eq!(fs::read_dir(path.join("store")).unwrap().count(), 0);
        use_once(path);
        assert!(stale.claim().is_err());
        let lease = plan(path).unwrap().claim().unwrap();
        assert_eq!(lease.path().unwrap(), path.join("store"));
        fs::rename(path.join("store"), path.join("old")).unwrap();
        fs::create_dir(path.join("store")).unwrap();
        fs::set_permissions(path.join("store"), fs::Permissions::from_mode(0o700)).unwrap();
        for name in [DISK, IMAGE] {
            fs::copy(path.join("old").join(name), path.join("store").join(name)).unwrap();
        }
        assert!(lease.path().is_err());
        drop(lease);
        assert!(plan(path).is_err(), "replacement with copied bytes");
    }

    #[test]
    fn partial_claim_or_reissued_permit_cannot_restart_or_rebootstrap() {
        for mode in [
            "marker-only",
            "both-claims",
            "missing-disk",
            "missing-image",
            "no-marker",
            "reissued",
            "damaged",
            "wrong-key",
            "no-credentials",
        ] {
            let dir = setup();
            let p = dir.path();
            use_once(p);
            let marker = p.join("cfg.r3.seed.used");
            let permit = p.join("cfg.r3.seed.init");
            let disk = p.join("store/.nats-r3");
            let image = p.join("store/raft.full");
            match mode {
                "marker-only" | "both-claims" | "no-credentials" => {
                    fs::remove_file(&image).unwrap();
                    fs::remove_file(&disk).unwrap();
                    if mode == "no-credentials" {
                        fs::remove_file(&marker).unwrap();
                    }
                    if mode == "both-claims" {
                        write(&permit, b"member-A\n");
                    }
                }
                "missing-disk" => fs::remove_file(&disk).unwrap(),
                "missing-image" => fs::remove_file(&image).unwrap(),
                "no-marker" => fs::remove_file(&marker).unwrap(),
                "reissued" => write(&permit, b"member-A\n"),
                "damaged" => write(&marker, b"short record"),
                "wrong-key" => {
                    assert!(Deployment::inspect(&p.join("cfg"), &p.join("store"))
                        .unwrap()
                        .bind("member-B", "group")
                        .is_err());
                    assert!(Deployment::inspect(&p.join("cfg"), &p.join("store"))
                        .unwrap()
                        .bind("member-A", "other")
                        .is_err());
                    continue;
                }
                _ => unreachable!(),
            }
            assert!(plan(p).is_err(), "{mode}");
        }
    }

    #[test]
    fn inputs_are_private_and_rechecked_before_claim() {
        for name in ["cfg", "cfg.r3.json", "cfg.r3.seed", "cfg.r3.seed.init"] {
            let dir = setup();
            let p = dir.path();
            let old = plan(p).unwrap();
            let input = p.join(name);
            write(&input, b"changed");
            assert!(old.claim().is_err());
            assert!(!p.join("cfg.r3.seed.used").exists());
            fs::set_permissions(&input, fs::Permissions::from_mode(0o644)).unwrap();
            assert!(plan(p).is_err());
            fs::set_permissions(&input, fs::Permissions::from_mode(0o600)).unwrap();
            fs::hard_link(&input, p.join("alias")).unwrap();
            assert!(plan(p).is_err());
            fs::remove_file(&input).unwrap();
            symlink(p.join("alias"), &input).unwrap();
            assert!(plan(p).is_err());
        }
    }
}
