// SPDX-License-Identifier: Apache-2.0
//! Crash boundary for updates to a locked, initialized voter. The link
//! between sync and rename authenticates an unpublished image. Only the
//! name raft.full ever counts for votes, commits, or snapshot recovery.
use crate::private::{err, require_private};
use nkeys::KeyPair;
use rustix::{
    fs::{linkat, openat, renameat, unlinkat, AtFlags, Dir, Mode, OFlags, CWD},
    io::Errno,
};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, MetadataExt},
    },
};

const ACTIVE: &str = "raft.full";
const PREFIX: &str = ".nats-r3-next-v1-";
const HEADER: usize = 40;
const MAX: u64 = 16 * 1024 * 1024 + HEADER as u64;

fn open(dir: &File, name: &str) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let file = File::from(openat(dir, name, flags, Mode::empty())?);
    require_private(&file, dir.metadata()?.uid())?;
    Ok(file)
}

fn header(file: &File) -> io::Result<[u8; HEADER]> {
    if file.metadata()?.len() > MAX {
        return Err(err("oversized voter image"));
    }
    let mut bytes = [0; HEADER];
    file.read_exact_at(&mut bytes, 0)?;
    if !matches!(&bytes[..8], b"NR3FULL1" | b"NR3SNAP2") {
        return Err(err("unexpected voter image format"));
    }
    Ok(bytes)
}

fn proof(dir: &File, next: &File) -> io::Result<[u8; 32]> {
    let active = open(dir, ACTIVE)?;
    let mut digest = Sha256::new();
    digest.update(b"nats-r3-unpublished-image-v1\0");
    for file in [dir, &active, next] {
        let meta = file.metadata()?;
        digest.update(meta.dev().to_le_bytes());
        digest.update(meta.ino().to_le_bytes());
    }
    for file in [&active, next] {
        digest.update(file.metadata()?.len().to_le_bytes());
        digest.update(header(file)?);
    }
    Ok(digest.finalize().into())
}

fn anonymous(dir: &File) -> io::Result<Option<File>> {
    let flags = OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC;
    match openat(dir, ".", flags, Mode::RUSR | Mode::WUSR) {
        Ok(fd) => Ok(Some(File::from(fd))),
        // Keep the original strictly checked writer on filesystems without O_TMPFILE.
        Err(Errno::OPNOTSUPP | Errno::ISDIR | Errno::INVAL) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn stage(dir: &File, key: &KeyPair, mut next: File, parts: [&[u8]; 4]) -> io::Result<String> {
    let meta = next.metadata()?;
    if meta.nlink() != 0 || meta.uid() != dir.metadata()?.uid() || meta.mode() & 0o7777 != 0o600 {
        return Err(err("expected a private anonymous inode"));
    }
    for bytes in parts {
        next.write_all(bytes)?;
    }
    next.sync_all()?;
    let signature = key
        .sign(&proof(dir, &next)?)
        .map_err(|_| err("cannot sign voter update"))?;
    let mut name = String::from(PREFIX);
    for b in signature {
        write!(&mut name, "{b:02x}").unwrap();
    }
    // An unprivileged service can link its own anonymous inode through procfs.
    // No destination can be replaced by linkat.
    let fd = format!("/proc/self/fd/{}", next.as_raw_fd());
    linkat(
        CWD,
        fd.as_str(),
        dir,
        name.as_str(),
        AtFlags::SYMLINK_FOLLOW,
    )?;
    Ok(name)
}

fn verify_contents(mut file: &File) -> io::Result<()> {
    let mut stored = [0; HEADER];
    file.read_exact(&mut stored)?;
    let mut digest = Sha256::new();
    let n = io::copy(&mut file.take(MAX + 1), &mut digest)?;
    if n + HEADER as u64 > MAX || digest.finalize()[..] != stored[8..] {
        return Err(err("damaged voter publication"));
    }
    Ok(())
}

/// The only admissible third name is a signed, complete, single-link inode
/// from this voter and this exact published generation. Never roll it forward.
pub(super) fn inspect(
    dir: &File,
    public: &str,
    marker: Option<&str>,
) -> io::Result<Option<String>> {
    let mut pending = None;
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .to_str()
            .map_err(|_| err("invalid voter entry"))?;
        if name.starts_with(PREFIX) && pending.replace(name.to_owned()).is_some() {
            return Err(err("ambiguous voter publications"));
        }
    }
    crate::private::entries(dir, [Some(ACTIVE), marker, pending.as_deref()])?;
    let Some(name) = pending else { return Ok(None) };
    let encoded = &name[PREFIX.len()..];
    if encoded.len() != 128
        || !encoded
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(err("invalid voter publication receipt"));
    }
    let mut sig = [0; 64];
    for (i, b) in sig.iter_mut().enumerate() {
        *b = u8::from_str_radix(&encoded[2 * i..2 * i + 2], 16)
            .map_err(|_| err("invalid receipt"))?;
    }
    let next = open(dir, &name)?;
    let digest = proof(dir, &next)?;
    KeyPair::from_public_key(public)
        .and_then(|k| k.verify(&digest, &sig))
        .map_err(|_| err("unrecognized voter publication"))?;
    verify_contents(&open(dir, ACTIVE)?)?;
    verify_contents(&next)?;
    Ok(Some(name))
}

/// Invoked only by a locked owner during a non-initial write. Discard a
/// certified interrupted update only after loading the original image and
/// only when another write is actually needed. Neither inspect nor -t mutates.
pub(super) fn replace(
    dir: &File,
    key: &KeyPair,
    marker: Option<&str>,
    parts: [&[u8]; 4],
) -> io::Result<bool> {
    let [magic, digest, body, snapshot] = parts;
    if !matches!(magic, b"NR3FULL1" | b"NR3SNAP2")
        || body.len().saturating_add(snapshot.len()) > MAX as usize - HEADER
        || digest
            != &Sha256::new()
                .chain_update(body)
                .chain_update(snapshot)
                .finalize()[..]
    {
        return Err(err("invalid voter publication payload"));
    }
    if let Some(name) = inspect(dir, &key.public_key(), marker)? {
        unlinkat(dir, name.as_str(), AtFlags::empty())?;
        dir.sync_all()?;
    }
    if !std::path::Path::new("/proc/self/fd").is_dir() {
        return Ok(false);
    }
    let Some(next) = anonymous(dir)? else {
        return Ok(false);
    };
    let name = stage(dir, key, next, parts)?;
    renameat(dir, name.as_str(), dir, ACTIVE)?;
    dir.sync_all()?;
    Ok(true)
}

#[cfg(test)]
mod tests;
