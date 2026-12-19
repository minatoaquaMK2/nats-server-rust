// SPDX-License-Identifier: Apache-2.0
//! Explicit cold takeover of a pinned, non-writable Go checkpoint.
//!
//! Stock Go v2.15.4 checks writability inside -sd/jetstream. Leave that
//! directory and every file below it non-writable, including during a swap.
//! Replacing a directory only needs write access to its parent. A read lease
//! additionally checks for earlier writable opens which chmod cannot revoke.
//! Require a trusted private directory, a dedicated unprivileged UID, a
//! stopped previous service and no privileged writers or external mode changes.
use super::*;
use rustix::fs::{accessat, Access, AtFlags};
use std::os::fd::AsRawFd;

/// Operator's expected identity of one stopped generation. Never discovered by
/// the broker. On restart supply a new observation if the generation advanced.
#[derive(Clone, PartialEq, Eq)]
pub struct GoTakeover {
    sha256: [u8; 32],
    durable: Option<(String, u64)>,
}

impl GoTakeover {
    /// Accept only a nonzero lowercase SHA-256 of the full directory receipt.
    pub fn new(pin: &str) -> io::Result<Self> {
        if pin.len() != 64
            || !pin
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err(invalid("expected lowercase SHA-256 receipt"));
        }
        let mut sha256 = [0; 32];
        for (i, v) in sha256.iter_mut().enumerate() {
            *v = u8::from_str_radix(&pin[2 * i..2 * i + 2], 16)
                .map_err(|_| invalid("invalid SHA-256"))?;
        }
        if sha256 == [0; 32] {
            return Err(invalid("missing takeover receipt"));
        }
        Ok(Self {
            sha256,
            durable: None,
        })
    }

    /// Require exactly this durable and independently known ACK position.
    pub fn with_durable(mut self, name: &str, floor: u64) -> io::Result<Self> {
        if !crate::subject::valid_name(name)
            || !(1..=disk::CHECKPOINT_ITEMS as u64).contains(&floor)
        {
            return Err(invalid("invalid durable name or ACK floor"));
        }
        self.durable = Some((name.to_owned(), floor));
        Ok(self)
    }
}

fn receipt(root: &fs::Metadata, tree: &Fingerprint) -> [u8; 32] {
    let mut sum = Sha256::new();
    sum.update(b"NATS-GO-TAKEOVER\x01");
    sum.update(root.dev().to_le_bytes());
    sum.update(root.ino().to_le_bytes());
    // PathBuf order compares components, i.e. a sorted, depth-first walk.
    for (rel, entry) in tree {
        let name = rel.as_os_str().as_encoded_bytes();
        sum.update((name.len() as u32).to_le_bytes());
        sum.update(name);
        sum.update(entry.device.to_le_bytes());
        sum.update(entry.inode.to_le_bytes());
        if let Some(bytes) = entry.hash {
            sum.update(b"F");
            sum.update(bytes);
        } else {
            sum.update(b"D");
        }
    }
    sum.finalize().into()
}

pub(super) fn check_permissions(path: &Path, meta: &fs::Metadata) -> io::Result<()> {
    let mode = if meta.is_dir() { 0o500 } else { 0o400 };
    if (!meta.is_file() && !meta.is_dir())
        || meta.uid() != rustix::process::geteuid().as_raw()
        || meta.mode() & 0o7777 != mode
        || accessat(CWD, path, Access::WRITE_OK, AtFlags::EACCESS) != Err(rustix::io::Errno::ACCESS)
    {
        return Err(invalid(
            "takeover requires non-writable 0500 directories and 0400 files",
        ));
    }
    Ok(())
}

fn checked_fd(dir: &Path, rel: &Path, entry: &Entry) -> io::Result<File> {
    let path = if rel.as_os_str().is_empty() {
        dir.to_owned()
    } else {
        dir.join(rel)
    };
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let m = f.metadata()?;
    if (m.dev(), m.ino()) != (entry.device, entry.inode)
        || m.is_dir() != entry.hash.is_none()
        || (!m.is_dir() && (!m.is_file() || m.nlink() != 1))
    {
        return Err(invalid("changed takeover entry"));
    }
    Ok(f)
}

// The root flock only serializes Rust. Leases alone can be broken. Check
// their status as well as the persistent permission and identity boundary.
pub(super) struct Leases(Vec<File>);
impl Leases {
    fn acquire(dir: &Path, tree: &Fingerprint) -> io::Result<Self> {
        let mut files = Vec::new();
        for (rel, entry) in tree {
            if entry.hash.is_some() {
                let f = checked_fd(dir, rel, entry)?;
                // SAFETY: F_SETLEASE takes an integer argument. The live,
                // read-only File owns this descriptor throughout the call.
                if unsafe { libc::fcntl(f.as_raw_fd(), libc::F_SETLEASE, libc::F_RDLCK) } != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        format!(
                            "cannot acquire Go FileStore read lease: {}",
                            io::Error::last_os_error()
                        ),
                    ));
                }
                files.push(f);
            }
        }
        Ok(Self(files))
    }

    pub(super) fn verify(&self) -> io::Result<()> {
        for f in &self.0 {
            // SAFETY: F_GETLEASE has no third argument or output pointer.
            if unsafe { libc::fcntl(f.as_raw_fd(), libc::F_GETLEASE) } != libc::F_RDLCK {
                return Err(invalid("Go FileStore read lease no longer held"));
            }
        }
        Ok(())
    }
}

// Only operate on our own staged or displaced tree. Never chmod the live
// name, even briefly. Never change permissions on a refused source.
pub(super) fn protect_stage(dir: &Path, tree: &Fingerprint) -> io::Result<Leases> {
    for (rel, entry) in tree.iter().rev() {
        let f = checked_fd(dir, rel, entry)?;
        let mode = if entry.hash.is_some() { 0o400 } else { 0o500 };
        f.set_permissions(fs::Permissions::from_mode(mode))?;
        f.sync_all()?;
    }
    if inspect(dir, Protection::Sealed)? != *tree {
        return Err(invalid("protected checkpoint changed"));
    }
    Leases::acquire(dir, tree)
}

pub(super) fn discard_stage(dir: &Path, tree: &Fingerprint) -> io::Result<()> {
    if !dir.file_name().is_some_and(|s| {
        s.as_encoded_bytes()
            .starts_with(GO_PENDING_PREFIX.as_bytes())
    }) || inspect(dir, Protection::Sealing)? != *tree
    {
        return Err(invalid("unrecognized pending tree"));
    }
    allow_removal(dir, tree)?;
    fs::remove_dir_all(dir)
}

pub(super) fn allow_removal(dir: &Path, tree: &Fingerprint) -> io::Result<()> {
    for (rel, entry) in tree.iter().rev() {
        if entry.hash.is_none() {
            checked_fd(dir, rel, entry)?.set_permissions(fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

impl Engine {
    /// Open in place without conversion, automatic initialization or repair.
    /// Only subsequent wire mutations may replace the pinned generation.
    pub fn take_over_go_store(root: impl AsRef<Path>, spec: &GoTakeover) -> io::Result<Self> {
        let root: PathBuf = root.as_ref().components().collect();
        parent(&root)?;
        let meta = fs::symlink_metadata(&root)?;
        if !meta.is_dir() || !private(&meta) || meta.uid() == 0 {
            return Err(invalid("private, unprivileged takeover root required"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
            .open(&root)?;
        FileExt::try_lock_exclusive(&lock)?;
        // ext filesystem family, tmpfs, or ramfs only. Do not make lease or
        // rename guarantees about network or overlay filesystems.
        let fs_type = rustix::fs::fstatfs(&lock)?.f_type as u32;
        if !matches!(fs_type, 0xef53 | 0x01021994 | 0x858458f6) {
            return Err(invalid("unsupported takeover filesystem"));
        }
        let path = root.join(LIVE);
        let committed = inspect(&path, Protection::Sealed)?;
        if committed.values().any(|e| e.device != meta.dev())
            || receipt(&meta, &committed) != spec.sha256
        {
            return Err(invalid("takeover directory receipt mismatch"));
        }
        let leases = Leases::acquire(&path, &committed)?;
        let writer = Writer {
            committed,
            leases: Some(leases),
        };
        writer.validate(&root, &lock, None)?;
        let limits = disk::Limits {
            max_input_bytes: (3 * disk::CHECKPOINT_BYTES) as usize,
            max_block_bytes: disk::CHECKPOINT_BYTES as usize,
            max_records: disk::CHECKPOINT_ITEMS,
            max_blocks: 1,
            max_consumers: usize::from(spec.durable.is_some()),
        };
        let snapshot = match &spec.durable {
            None => disk::ReadOnlyFileStore::open_with_limits(&root, limits),
            Some((name, floor)) => {
                disk::ReadOnlyFileStore::open_acknowledged(&root, limits, name, *floor)
            }
        }
        .map_err(io::Error::other)?
        .into_stream();
        if !writer
            .committed
            .contains_key(&Path::new(STREAMS).join(&snapshot.name).join("msgs/1.blk"))
        {
            return Err(invalid("expected first block"));
        }
        let state = profile::recover(snapshot)?;
        writer.validate(&root, &lock, None)?;
        let store = Store {
            dir: root,
            _lock: lock,
            mode: Mode::Go(Box::new(writer)),
        };
        Ok(Self::from_store(store, state))
    }
}

#[test]
fn unleased_reader_cannot_pass_the_lease_check() {
    let lab = tempfile::tempdir().unwrap();
    let file = lab.path().join("readable");
    fs::write(&file, b"data").unwrap();
    let lease = Leases(vec![File::open(file).unwrap()]);
    assert!(lease.verify().is_err());
}
