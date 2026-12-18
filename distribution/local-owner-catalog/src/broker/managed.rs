// SPDX-License-Identifier: Apache-2.0
//! Reserve the whole owner namespace once. Its installation receipt lives
//! outside the catalog, so a lost or substituted catalog is not a first run.
//! No server keys, routes or member names are stored in the receipt.
use super::*;
use crate::Stamp;
use rustix::fs::{mkdirat, renameat_with, Mode, RenameFlags};

pub(super) const ROOT: &str = ".nats-r3";
const RECEIPT: &str = ".nats-r3.install";
const PENDING: &str = ".nats-r3.pending";
const LIMIT: usize = 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u32,
    uid: u32,
    home: Stamp,
    directory: Stamp,
    namespace: String,
}

pub(super) fn overlaps(home: &Path, data: &Path) -> bool {
    [ROOT, RECEIPT, PENDING].iter().any(|name| {
        let path = home.join(name);
        data.starts_with(&path) || path.starts_with(data)
    })
}

/// The existing home descriptor is the first-use lock. No lock file, mkdir,
/// fallback directory or cleanup is needed to inspect an uninstalled home.
pub(super) fn discover(home: &Anchor, lock: &LockedDir) -> io::Result<Option<OwnerCatalog>> {
    home.open()?;
    let root = home.path.join(ROOT);
    let installed = exists(&home.path.join(RECEIPT))?;
    let present = exists(&root)?;
    if exists(&home.path.join(PENDING))? || installed != present {
        return Err(err("incomplete automatic owner installation"));
    }
    if !installed {
        return Ok(None);
    }
    let receipt: Receipt = private::read(lock, RECEIPT, home.uid, LIMIT)?;
    let owner = OwnerCatalog::open(&root)?;
    if receipt.version != 1
        || receipt.uid != home.uid
        || receipt.home != home.stamp
        || receipt.directory != owner.anchor.stamp
        || receipt.namespace != owner.namespace()
    {
        return Err(err("automatic owner installation changed"));
    }
    home.open()?;
    Ok(Some(owner))
}

/// Only after both listeners are reserved and a second inspection under
/// the same home lock proves this is an unused deployment. A crash leaves
/// either the complete pair or a recognizable, non-reusable partial state.
pub(super) fn install(home: &Anchor, lock: &LockedDir) -> io::Result<OwnerCatalog> {
    mkdirat(&**lock, PENDING, Mode::RWXU)?;
    let owner = OwnerCatalog::install(&home.path.join(PENDING), true)?;
    let receipt = Receipt {
        version: 1,
        uid: home.uid,
        home: home.stamp,
        directory: owner.anchor.stamp,
        namespace: owner.namespace,
    };
    // Persist the receipt before publishing the complete directory. Neither
    // publication may replace an entry, even if the entry is a dangling link.
    private::write(lock, RECEIPT, home.uid, &receipt, LIMIT, false)?;
    renameat_with(&**lock, PENDING, &**lock, ROOT, RenameFlags::NOREPLACE)?;
    lock.sync_all()?;
    discover(home, lock)?.ok_or_else(|| err("missing automatic owner after installation"))
}
