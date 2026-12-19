// SPDX-License-Identifier: Apache-2.0
//! File-descriptor based local Unix state. Never follow an untrusted link.
use fs2::FileExt;
use rand::{rngs::OsRng, RngCore};
use rustix::{
    fs::{
        open, openat, renameat, renameat_with, unlinkat, AtFlags, Dir, Mode, OFlags, RenameFlags,
    },
    process::{geteuid, getuid},
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, Metadata, Permissions},
    io::{self, Read, Write},
    ops::Deref,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};

pub(super) const OWNER: &str = "owner-v1.catalog";
pub(super) const STORE: &str = "identity-v1.local";
const MAGIC: &[u8; 8] = b"NROC0001";
const HEADER: usize = MAGIC.len() + 32;

pub(super) fn err(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn permission(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Stamp {
    device: u64,
    inode: u64,
}

fn stamp(meta: &Metadata) -> Stamp {
    Stamp {
        device: meta.dev(),
        inode: meta.ino(),
    }
}

/// Owner's scoped flock. Linux associates flock with the open file
/// description, so a sibling fork-before-exec may transiently retain
/// a CLOEXEC descriptor even after the owning thread closes its handle.
/// Release our own successfully acquired lock at guard drop, not when
/// the last unrelated descriptor finally closes. No other lock is
/// opened, retried or unlocked here.
pub(super) struct LockedDir(File);

impl LockedDir {
    pub(super) fn exclusive(directory: File) -> io::Result<Self> {
        FileExt::try_lock_exclusive(&directory)?;
        Ok(Self(directory))
    }
}

impl Deref for LockedDir {
    type Target = File;
    fn deref(&self) -> &File {
        &self.0
    }
}

impl Drop for LockedDir {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

pub(super) struct Anchor {
    pub(super) path: PathBuf,
    pub(super) stamp: Stamp,
    pub(super) uid: u32,
    private: bool,
}

impl Anchor {
    pub(super) fn capture(path: &Path) -> io::Result<(Self, File)> {
        Self::capture_checked(path, true)
    }

    /// Existing parents may be searchable, but no other UID may write
    /// them. The catalog, data and member directories remain strictly 0700.
    pub(super) fn parent(path: &Path) -> io::Result<(Self, File)> {
        let (anchor, dir) = Self::capture_checked(path, false)?;
        if path.as_os_str() != anchor.path.as_os_str() {
            return Err(err("ambiguous owner parent path"));
        }
        Ok((anchor, dir))
    }

    fn capture_checked(path: &Path, private: bool) -> io::Result<(Self, File)> {
        // The effective and real owner must be the same; setuid is not a profile.
        let uid = getuid();
        if uid != geteuid() {
            return Err(permission(
                "setuid process is not an owner-local deployment",
            ));
        }
        let uid = uid.as_raw();
        let (path, file, stamp) = walk(path, uid, private)?;
        let this = Self {
            path,
            stamp,
            uid,
            private,
        };
        Ok((this, file))
    }

    pub(super) fn open(&self) -> io::Result<File> {
        if getuid().as_raw() != self.uid || geteuid().as_raw() != self.uid {
            return Err(permission("process owner changed"));
        }
        let (_, file, stamp) = walk(&self.path, self.uid, self.private)?;
        if stamp != self.stamp {
            return Err(err("private directory was replaced"));
        }
        Ok(file)
    }
}

/// Reject unowned/writable non-sticky ancestors. For a root-owned or owner-
/// owned sticky ancestor (such as /tmp), the next component still has to
/// pass the following owner check; others cannot rename that component.
fn ancestor(meta: &Metadata, uid: u32) -> io::Result<()> {
    if !meta.is_dir()
        || ![0, uid].contains(&meta.uid())
        || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0)
    {
        return Err(permission("untrusted directory ancestor"));
    }
    Ok(())
}

fn walk(path: &Path, uid: u32, private: bool) -> io::Result<(PathBuf, File, Stamp)> {
    let mut parts = path.components().peekable();
    if parts.next() != Some(Component::RootDir) || parts.peek().is_none() {
        return Err(err("expected an absolute private directory below root"));
    }
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut file = File::from(open("/", flags, Mode::empty())?);
    let mut canonical = PathBuf::from("/");
    for part in parts {
        let Component::Normal(segment) = part else {
            return Err(err("non-normal directory component"));
        };
        let meta = file.metadata()?;
        ancestor(&meta, uid)?;
        file = File::from(openat(&file, segment, flags, Mode::empty())?);
        canonical.push(segment);
    }
    let meta = file.metadata()?;
    let owned = meta.is_dir() && meta.uid() == uid;
    if private {
        if !owned || meta.mode() & 0o7777 != 0o700 {
            return Err(permission("expected owner-owned mode 0700 directory"));
        }
    } else if !owned || meta.mode() & 0o7722 != 0o700 {
        return Err(permission("unsafe parent directory owner or permissions"));
    }
    Ok((canonical, file, stamp(&meta)))
}

pub(super) fn only_entry(directory: &File, expected: Option<&str>) -> io::Result<()> {
    entries(directory, [expected, None])
}

pub(super) fn entries<const N: usize>(
    directory: &File,
    mut expected: [Option<&str>; N],
) -> io::Result<()> {
    for entry in Dir::read_from(directory)? {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if name == b"." || name == b".." {
            continue;
        }
        if let Some(slot) = expected
            .iter_mut()
            .find(|s| s.is_some_and(|x| x.as_bytes() == name))
        {
            *slot = None;
        } else {
            return Err(err(
                "unexpected data or incomplete owner state in private directory",
            ));
        }
    }
    if expected.iter().any(Option::is_some) {
        return Err(err(
            "expected durable owner state is missing; refusing automatic reprovision",
        ));
    }
    Ok(())
}

pub(super) fn require_private(file: &File, uid: u32) -> io::Result<()> {
    let meta = file.metadata()?;
    if !meta.is_file() || meta.uid() != uid || meta.nlink() != 1 || meta.mode() & 0o7777 != 0o600 {
        return Err(permission(
            "expected one-link owner-owned mode 0600 regular file",
        ));
    }
    Ok(())
}

pub(super) fn entropy() -> io::Result<[u8; 32]> {
    let mut bytes = [0u8; 32];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| io::Error::other("system randomness unavailable"))?;
    Ok(bytes)
}

pub(super) fn random_id() -> io::Result<String> {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut s = String::with_capacity(64);
    for b in entropy()? {
        s.push(HEX[usize::from(b >> 4)] as char);
        s.push(HEX[usize::from(b & 15)] as char);
    }
    Ok(s)
}

pub(super) fn read<T: DeserializeOwned + Serialize>(
    directory: &File,
    filename: &str,
    uid: u32,
    max_length: usize,
) -> io::Result<T> {
    // Do not follow symlinks or block on FIFO/device before type validation.
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let file = File::from(openat(directory, filename, flags, Mode::empty())?);
    require_private(&file, uid)?;
    let mut data = Vec::new();
    file.take((max_length + HEADER + 1) as u64)
        .read_to_end(&mut data)?;
    if !(HEADER..=max_length + HEADER).contains(&data.len())
        || &data[..MAGIC.len()] != MAGIC
        || data[MAGIC.len()..HEADER] != Sha256::digest(&data[HEADER..])[..]
    {
        return Err(err("invalid owner state length, magic or checksum"));
    }
    let parsed =
        serde_json::from_slice::<T>(&data[HEADER..]).map_err(|_| err("malformed owner state"))?;
    if serde_json::to_vec(&parsed).map_err(|_| err("could not encode owner state"))?
        != data[HEADER..]
    {
        return Err(err("noncanonical owner state"));
    }
    Ok(parsed)
}

struct Scratch<'a> {
    location: &'a File,
    name: String,
    needs_unlink: bool,
}

impl Drop for Scratch<'_> {
    fn drop(&mut self) {
        if self.needs_unlink {
            let _ = unlinkat(self.location, self.name.as_str(), AtFlags::empty());
        }
    }
}

/// Caller holds the directory lock. A leftover scratch after abrupt exit
/// is fail-closed on reopen (no cleanup of state not proved rolled back).
pub(super) fn write<T: Serialize>(
    directory: &File,
    filename: &str,
    uid: u32,
    document: &T,
    max_length: usize,
    replace: bool,
) -> io::Result<()> {
    let data = serde_json::to_vec(document).map_err(|_| err("could not encode owner state"))?;
    if data.len() > max_length {
        return Err(err("owner state exceeded size limit"));
    }
    let name = format!(".owner-write-{}", random_id()?);
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let mut file = File::from(openat(
        directory,
        name.as_str(),
        flags,
        Mode::RUSR | Mode::WUSR,
    )?);
    let mut scratch = Scratch {
        location: directory,
        name,
        needs_unlink: true,
    };
    file.set_permissions(Permissions::from_mode(0o600))?;
    require_private(&file, uid)?;
    file.write_all(MAGIC)?;
    file.write_all(&Sha256::digest(&data))?;
    file.write_all(&data)?;
    file.sync_all()?;
    if replace {
        renameat(directory, scratch.name.as_str(), directory, filename)?;
    } else {
        // Require real atomic no-replace rather than check then overwrite.
        // Unsupported Linux filesystem semantics are an error.
        renameat_with(
            directory,
            scratch.name.as_str(),
            directory,
            filename,
            RenameFlags::NOREPLACE,
        )?;
    }
    scratch.needs_unlink = false;
    directory.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orderly_drop_releases_our_flock_even_with_a_retained_alias() {
        use std::os::unix::fs::DirBuilderExt;
        let root = tempfile::tempdir().unwrap();
        let private = root.path().join("owner-root");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&private)
            .unwrap();
        let (anchor, raw) = Anchor::capture(&private).unwrap();
        // Same open-file description, as inherited by a not-yet-exec'd
        // child. This deterministic test does not depend on fork scheduling.
        let retained = raw.try_clone().unwrap();
        let owner = LockedDir::exclusive(raw).unwrap();
        let contender = anchor.open().unwrap();
        let error = FileExt::try_lock_exclusive(&contender).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        drop(owner);
        assert!(FileExt::try_lock_exclusive(&contender).is_ok());
        retained.metadata().unwrap();
        drop(retained);
    }
}
