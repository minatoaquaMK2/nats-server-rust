// SPDX-License-Identifier: Apache-2.0
//! Explicit Linux FileStore writers. There is exactly one authoritative tree, -sd/jetstream.
//! A Rust directory lock does not exclude Go. The operator must ensure exclusive
//! access to a trusted private parent. Fully stop the previous service before a switch.
use super::{Mode, Store};
use crate::{Engine, State};
use fs2::FileExt;
use nats_store_compat as disk;
use rustix::fs::{renameat_with, RenameFlags, CWD};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use tempfile::TempDir;

mod profile;
mod takeover;
pub(crate) use profile::{check_consumer, check_publish, check_stream};
pub use takeover::GoTakeover;
#[cfg(test)]
mod tests;

/// A pending writer tree must not be treated as an empty native store,
/// even if damage has removed the active directory.
pub const GO_PENDING_PREFIX: &str = "nats-write-pending-";
const LIVE: &str = "jetstream";
const STREAMS: &str = "$G/streams";

fn invalid(reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("Go FileStore: {reason}"),
    )
}

pub(super) fn reject_parallel(root: &Path) -> io::Result<()> {
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .as_encoded_bytes()
            .starts_with(GO_PENDING_PREFIX.as_bytes())
        {
            return Err(invalid(
                "cannot open an interrupted write as a native store",
            ));
        }
        if (name == LIVE || name == "streams" || name == "$G")
            && (!entry.file_type()?.is_dir()
                || fs::read_dir(entry.path())?.next().transpose()?.is_some())
        {
            return Err(invalid("cannot open a parallel native Rust store"));
        }
    }
    Ok(())
}

fn private(meta: &fs::Metadata) -> bool {
    meta.uid() == rustix::process::geteuid().as_raw()
        && meta.mode() & 0o7777 == if meta.is_dir() { 0o700 } else { 0o600 }
}

fn parent(root: &Path) -> io::Result<&Path> {
    if !root.is_absolute() || root.components().any(|c| c == Component::ParentDir) {
        return Err(invalid("expected absolute path without parent traversal"));
    }
    let parent = root.parent().ok_or_else(|| invalid("missing parent"))?;
    for p in parent.ancestors() {
        let m = fs::symlink_metadata(p)?;
        if !m.is_dir() || (p == parent && !private(&m)) {
            return Err(invalid("expected real ancestors and a private 0700 parent"));
        }
    }
    Ok(parent)
}

fn staging(dir: &Path) -> io::Result<TempDir> {
    tempfile::Builder::new()
        .prefix(GO_PENDING_PREFIX)
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(dir)
}

fn layout(path: &Path) -> io::Result<()> {
    for child in ["$G", STREAMS] {
        fs::DirBuilder::new().mode(0o700).create(path.join(child))?;
    }
    Ok(())
}

fn sync_layout(path: &Path) -> io::Result<()> {
    for dir in [path.join(STREAMS), path.join("$G"), path.to_owned()] {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

// Track the tree we wrote. Even identical bytes in a replacement file must not
// authorize overwriting an unexpected store. Never follow links or special files.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    device: u64,
    inode: u64,
    hash: Option<[u8; 32]>,
}
type Fingerprint = BTreeMap<PathBuf, Entry>;

fn fingerprint(path: &Path) -> io::Result<Fingerprint> {
    inspect(path, Protection::Private)
}

#[derive(Clone, Copy)]
enum Protection {
    Private,
    Sealed,
    // A failed staging operation may have sealed only part of the tree.
    Sealing,
}

fn inspect(path: &Path, protection: Protection) -> io::Result<Fingerprint> {
    fn visit(
        dir: &Path,
        rel: &Path,
        map: &mut Fingerprint,
        budget: &mut u64,
        protection: Protection,
    ) -> io::Result<()> {
        if map.len() >= 24 || rel.components().count() > 6 {
            return Err(invalid("unexpected directory shape"));
        }
        let path = if rel.as_os_str().is_empty() {
            dir.to_owned()
        } else {
            dir.join(rel)
        };
        let m = fs::symlink_metadata(&path)?;
        match protection {
            Protection::Private | Protection::Sealing if private(&m) => {}
            Protection::Private => return Err(invalid("owner or permissions changed")),
            Protection::Sealed | Protection::Sealing => takeover::check_permissions(&path, &m)?,
        }
        let hash = if m.is_dir() {
            None
        } else if m.is_file() && m.nlink() == 1 && m.len() <= *budget {
            let f = OpenOptions::new()
                .read(true)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
                .open(&path)?;
            let mut digest = Sha256::new();
            let bytes = io::copy(&mut f.take(m.len() + 1), &mut digest)?;
            if bytes != m.len() {
                return Err(invalid("file changed while reading"));
            }
            *budget -= bytes;
            Some(digest.finalize().into())
        } else {
            return Err(invalid("unexpected file, link or size"));
        };
        map.insert(
            rel.to_owned(),
            Entry {
                device: m.dev(),
                inode: m.ino(),
                hash,
            },
        );
        if m.is_dir() {
            for child in fs::read_dir(path)? {
                visit(dir, &rel.join(child?.file_name()), map, budget, protection)?;
            }
        }
        Ok(())
    }
    let mut map = BTreeMap::new();
    // One 8 MiB block plus subject index and optional pull state.
    let mut budget = 3 * disk::CHECKPOINT_BYTES;
    visit(path, Path::new(""), &mut map, &mut budget, protection)?;
    Ok(map)
}

pub(super) struct Writer {
    committed: Fingerprint,
    leases: Option<takeover::Leases>,
}

impl Engine {
    /// Create a fresh, single-use standalone Go FileStore under a private Linux
    /// directory. Never resumes, migrates or replaces an existing directory.
    pub fn create_go_file_store(root: impl AsRef<Path>) -> io::Result<Self> {
        let root: PathBuf = root.as_ref().components().collect();
        let parent = parent(&root)?;
        let name = root
            .file_name()
            .ok_or_else(|| invalid("missing store name"))?;
        match fs::symlink_metadata(&root) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(invalid("create requires a new store directory")),
        }
        let parent_fd = File::open(parent)?;
        let stage = staging(parent)?;
        let lock = File::open(stage.path())?;
        FileExt::try_lock_exclusive(&lock)?;
        let live = stage.path().join(LIVE);
        fs::DirBuilder::new().mode(0o700).create(&live)?;
        layout(&live)?;
        sync_layout(&live)?;
        lock.sync_all()?;
        let writer = Writer {
            committed: fingerprint(&live)?,
            leases: None,
        };
        renameat_with(CWD, stage.path(), &parent_fd, name, RenameFlags::NOREPLACE)?;
        let _ = stage.keep(); // The directory now lives at the requested path.
        parent_fd.sync_all()?;
        writer.validate(&root, &lock, None)?;
        let store = Store {
            dir: root,
            _lock: lock,
            mode: Mode::Go(Box::new(writer)),
        };
        Ok(Self::from_store(store, State::default()))
    }
}

impl Writer {
    fn protection(&self) -> Protection {
        if self.leases.is_some() {
            Protection::Sealed
        } else {
            Protection::Private
        }
    }

    pub(super) fn validate(
        &self,
        root: &Path,
        lock: &File,
        stage: Option<&OsStr>,
    ) -> io::Result<()> {
        parent(root)?;
        let m = fs::symlink_metadata(root)?;
        let held = lock.metadata()?;
        if !m.is_dir() || !private(&m) || (m.dev(), m.ino()) != (held.dev(), held.ino()) {
            return Err(invalid("store root changed"));
        }
        for child in fs::read_dir(root)? {
            let name = child?.file_name();
            if name != LIVE && Some(name.as_os_str()) != stage {
                return Err(invalid("unexpected entry in store"));
            }
        }
        if inspect(&root.join(LIVE), self.protection())? != self.committed {
            return Err(invalid("committed tree changed"));
        }
        if let Some(leases) = &self.leases {
            leases.verify()?;
        }
        Ok(())
    }

    pub(super) fn save(&mut self, root: &Path, lock: &File, state: &State) -> io::Result<()> {
        self.validate(root, lock, None)?;
        let image = profile::checkpoint(state)?;
        let stage = staging(root)?;
        layout(stage.path())?;
        let dir = stage.path().join(STREAMS).join(&image.name);
        disk::write_go_checkpoint(&image, &dir).map_err(io::Error::other)?;
        sync_layout(stage.path())?;
        let next = fingerprint(stage.path())?;
        let temp = stage
            .path()
            .file_name()
            .ok_or_else(|| invalid("missing stage"))?;
        let exchange = || -> io::Result<()> {
            self.validate(root, lock, Some(temp))?;
            renameat_with(lock, temp, lock, LIVE, RenameFlags::EXCHANGE)?;
            Ok(())
        };
        let leases = if self.leases.is_some() {
            let result = takeover::protect_stage(stage.path(), &next).and_then(|leases| {
                exchange()?;
                Ok(leases)
            });
            match result {
                Ok(leases) => Some(leases),
                Err(error) => {
                    // Do not assume that a failed syscall left names intact.
                    // Keep ambiguous siblings for inspection, including when
                    // either side of the exchange no longer matches its pin.
                    let unchanged = self.validate(root, lock, Some(temp)).is_ok();
                    let path = stage.keep();
                    if unchanged {
                        takeover::discard_stage(&path, &next)?;
                        lock.sync_all()?;
                    }
                    return Err(error);
                }
            }
        } else {
            exchange()?;
            None
        };
        // A crash leaves the complete old or new tree at the only live name.
        // Never promote a pending sibling. Sync the switch before cleanup.
        let previous = stage.keep();
        lock.sync_all()?;
        if inspect(&previous, self.protection())? != self.committed {
            return Err(invalid("unexpected displaced tree"));
        }
        if self.leases.is_some() {
            takeover::allow_removal(&previous, &self.committed)?;
        }
        fs::remove_dir_all(previous)?;
        lock.sync_all()?;
        self.committed = next;
        self.leases = leases;
        self.validate(root, lock, None)
    }
}
