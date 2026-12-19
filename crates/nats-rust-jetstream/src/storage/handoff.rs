// SPDX-License-Identifier: Apache-2.0
//! Explicitly selected, already committed Linux stores. No source path is
//! recorded or reopened. The parent directory lock only coordinates Rust.
use super::{Image, Store, FORMAT};
use crate::Engine;
use fs2::FileExt;
use rand::{rngs::OsRng, RngCore};
use sha2::{Digest, Sha256};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;

pub use super::{NAMESPACE, RECEIPT};
const DIR: &str = "jetstream-rust/$G/handoff-v1";
const STATE: &str = "state.bin";
const MAGIC: &[u8] = b"NATS-RUST-HANDOFF\x01";
const LIMIT: usize = 64 * 1024 * 1024;

/// Public store identifier, not an authentication credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Id(u128);

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("handoff: {reason}"))
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl FromStr for Id {
    type Err = io::Error;
    fn from_str(s: &str) -> io::Result<Self> {
        let id = u128::from_str_radix(s, 16).ok().map(Self);
        id.filter(|id| id.0 != 0 && id.to_string() == s)
            .ok_or_else(|| invalid("expected a nonzero 32-character lowercase hexadecimal ID"))
    }
}

fn owner(root: &Path) -> io::Result<(PathBuf, File)> {
    if root.components().any(|p| p == Component::ParentDir) {
        return Err(invalid("parent traversal in target"));
    }
    let path: PathBuf = root.components().collect();
    for p in path.ancestors().filter(|p| !p.as_os_str().is_empty()) {
        if !fs::symlink_metadata(p)?.is_dir() {
            return Err(invalid("expected real directory ancestors"));
        }
    }
    let file = File::open(&path)?;
    FileExt::try_lock_exclusive(&file)?;
    let m = file.metadata()?;
    if m.mode() & 0o777 != 0o700 {
        return Err(invalid("expected a private 0700 target"));
    }
    Ok((path, file))
}

fn exact(path: &Path, entries: &[&str], uid: u32) -> io::Result<()> {
    let m = fs::symlink_metadata(path)?;
    if !m.is_dir() || m.mode() & 0o777 != 0o700 || m.uid() != uid {
        return Err(invalid("foreign, linked or non-private directory"));
    }
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if !entries.iter().any(|s| entry.file_name() == *s) {
            return Err(invalid("unexpected entry in handoff store"));
        }
    }
    Ok(())
}

fn regular(path: &Path, uid: u32) -> io::Result<fs::Metadata> {
    let m = fs::symlink_metadata(path)?;
    if !m.is_file() || m.mode() & 0o777 != 0o600 || m.nlink() != 1 || m.uid() != uid {
        return Err(invalid("expected a private single-link regular file"));
    }
    Ok(m)
}

fn read(path: &Path, uid: u32, limit: usize) -> io::Result<Vec<u8>> {
    let m = regular(path, uid)?;
    if m.len() > limit as u64 {
        return Err(invalid("file size limit"));
    }
    let file = File::open(path)?;
    let mut bytes = Vec::with_capacity(m.len() as usize);
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != m.len() {
        return Err(invalid("file changed during read"));
    }
    Ok(bytes)
}

fn check_image(bytes: &[u8]) -> io::Result<Image> {
    if bytes.len() > LIMIT {
        return Err(invalid("native image exceeds 64 MiB"));
    }
    let image: Image = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    if image.format != FORMAT || !image.state.valid_image() {
        return Err(invalid("incompatible native image"));
    }
    Ok(image)
}

// One file is the unit of commit. Never accept an unbound native snapshot
// or a leftover state.new as a substitute for the committed image.
pub(super) struct Binding {
    root: PathBuf,
    id: Id,
    committed: Option<fs::Metadata>,
}

impl Binding {
    pub(super) fn encode(&self, image: &Image, out: &mut impl Write) -> io::Result<()> {
        let bytes = serde_json::to_vec(image).map_err(io::Error::other)?;
        if bytes.len() > LIMIT {
            return Err(invalid("native image exceeds 64 MiB"));
        }
        out.write_all(MAGIC)?;
        out.write_all(&self.id.0.to_le_bytes())?;
        out.write_all(&Sha256::digest(&bytes))?;
        out.write_all(&bytes)
    }

    fn validate(&self, lock: &File) -> io::Result<u32> {
        let owner = lock.metadata()?;
        let uid = owner.uid();
        let current = fs::symlink_metadata(&self.root)?;
        if (owner.dev(), owner.ino()) != (current.dev(), current.ino()) {
            return Err(invalid("store root replaced while open"));
        }
        exact(&self.root, &[RECEIPT, "jetstream-rust"], uid)?;
        if read(&self.root.join(RECEIPT), uid, 33)? != format!("{}\n", self.id).as_bytes() {
            return Err(invalid("wrong store identity"));
        }
        exact(&self.root.join("jetstream-rust"), &["$G"], uid)?;
        exact(&self.root.join("jetstream-rust/$G"), &[NAMESPACE], uid)?;
        exact(&self.root.join(DIR), &[STATE, "state.new"], uid)?;
        Ok(uid)
    }

    pub(super) fn committed(&mut self, lock: &File) -> io::Result<()> {
        let uid = self.validate(lock)?;
        self.committed = Some(regular(&self.root.join(DIR).join(STATE), uid)?);
        Ok(())
    }

    // Private, trusted tree under an exclusive lease. Catch accidental
    // replacement or loss between publishes, including a foreign temp file.
    pub(super) fn prepare(&self, lock: &File, tmp: &Path) -> io::Result<File> {
        let uid = self.validate(lock)?;
        match (
            &self.committed,
            regular(&self.root.join(DIR).join(STATE), uid),
        ) {
            (None, Err(e)) if e.kind() == io::ErrorKind::NotFound => (),
            (Some(old), Ok(now))
                if old.dev() == now.dev()
                    && old.ino() == now.ino()
                    && old.len() == now.len()
                    && old.ctime() == now.ctime()
                    && old.ctime_nsec() == now.ctime_nsec() =>
            {
                ()
            }
            _ => return Err(invalid("committed state missing or changed while open")),
        }
        match regular(tmp, uid) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            result => {
                result?;
                // A crash before rename can leave an uncommitted file.
                fs::remove_file(tmp)?;
            }
        }
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(tmp)
    }
}

fn decode(bytes: &[u8], id: Id) -> io::Result<&[u8]> {
    let data = bytes
        .strip_prefix(MAGIC)
        .and_then(|b| b.strip_prefix(&id.0.to_le_bytes()))
        .filter(|b| b.len() >= 32)
        .ok_or_else(|| invalid("unrecognized or mismatched committed image"))?;
    let (digest, body) = data.split_at(32);
    if Sha256::digest(body)[..] != *digest {
        return Err(invalid("image checksum mismatch"));
    }
    Ok(body)
}

fn acquire(root: &Path, id: Id) -> io::Result<(Store, Vec<u8>)> {
    let (root, lock) = owner(root)?;
    let dir = root.join(DIR);
    let mut binding = Binding {
        root,
        id,
        committed: None,
    };
    binding.committed(&lock)?;
    let uid = lock.metadata()?.uid();
    let tmp = dir.join("state.new");
    match regular(&tmp, uid) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        result => {
            result?;
        }
    }
    let data = read(&dir.join(STATE), uid, LIMIT + MAGIC.len() + 16 + 32)?;
    Ok((
        Store {
            dir,
            _lock: lock,
            mode: super::Mode::Handoff(Box::new(binding)),
        },
        data,
    ))
}

/// Open a committed handoff without creating files or consulting the Go copy.
pub fn open(root: &Path, id: Id) -> io::Result<Engine> {
    let (store, data) = acquire(root, id)?;
    let image = check_image(decode(&data, id)?)?;
    Ok(Engine::from_store(store, image.state))
}

/// Keep the same exclusive lease as the broker throughout a stopped export.
pub struct LockedImage {
    _store: Store,
    bytes: Vec<u8>,
}

impl LockedImage {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub fn locked_image(root: &Path, id: Id) -> io::Result<LockedImage> {
    let (store, data) = acquire(root, id)?;
    let body = decode(&data, id)?;
    check_image(body)?;
    Ok(LockedImage {
        _store: store,
        bytes: body.to_vec(),
    })
}

/// Build the contents of an empty, unpublished staging directory. The caller
/// must sync the full tree and publish it with a no-replace directory rename.
pub fn create_staged(root: &Path, native: &[u8]) -> io::Result<Id> {
    let image = check_image(native)?;
    if image.state.streams.len() != 1 {
        return Err(invalid("expected one imported stream"));
    }
    let (root, lock) = owner(root)?;
    exact(&root, &[], lock.metadata()?.uid())?;
    let mut random = [0; 16];
    OsRng
        .try_fill_bytes(&mut random)
        .map_err(io::Error::other)?;
    let id = Id(u128::from_le_bytes(random));
    if id.0 == 0 {
        return Err(invalid("zero store identity"));
    }
    let mut receipt = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(root.join(RECEIPT))?;
    writeln!(receipt, "{id}")?;
    receipt.sync_all()?;
    let dir = root.join(DIR);
    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&dir)?;
    let mut store = Store {
        dir,
        _lock: lock,
        mode: super::Mode::Handoff(Box::new(Binding {
            root: root.clone(),
            id,
            committed: None,
        })),
    };
    store.save(&image.state)?;
    drop(store);
    drop(open(&root, id)?);
    Ok(id)
}

#[cfg(test)]
mod tests;
