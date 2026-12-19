// SPDX-License-Identifier: Apache-2.0
//! Linux-only owner-local enrollment and broker identity storage.
//!
//! This crate never binds a socket, confers a vote, admits a route, or
//! enables JetStream. The broker adapter hands the trusted host a locked
//! disk and signer. The host must verify quorum and committed membership.
#![forbid(unsafe_code)]
#![cfg(target_os = "linux")]

use nkeys::{KeyPair, KeyPairType};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io,
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
};

pub mod attestation;
pub mod broker;
pub mod enrollment;
pub mod pinned;
mod private;
mod publication;
use private::{err, Anchor, LockedDir, Stamp, OWNER, STORE};

pub mod genesis;

const VERSION: u32 = 1;
const MAX_FENCES: usize = 256;
const MAX_CATALOG: usize = 256 * 1024;
const MAX_IDENTITY: usize = 4096;

/// The canonical rendezvous scope of one *closed local* deployment, not
/// a membership list. The system-account/domain profile is version-fixed.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    cluster: String,
    hull: [u16; 3],
}

impl Scope {
    /// Candidate local sockets must be distinct numeric IPv4 loopback ports.
    /// Nothing in this API turns configured seed URLs into voter identities.
    pub fn new(cluster: &str, addresses: [SocketAddrV4; 3]) -> io::Result<Self> {
        if addresses.iter().any(|x| *x.ip() != Ipv4Addr::LOCALHOST) {
            return Err(err("owner catalog supports only numeric 127.0.0.1"));
        }
        let mut hull = addresses.map(|x| x.port());
        hull.sort_unstable();
        let this = Self {
            cluster: cluster.into(),
            hull,
        };
        if !this.valid() {
            return Err(err(
                "expected a named scope and exactly three distinct high ports",
            ));
        }
        Ok(this)
    }

    fn valid(&self) -> bool {
        identifier(&self.cluster)
            && self.hull[0] >= 1024
            && self.hull.windows(2).all(|p| p[0] < p[1])
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.hull.iter().any(|p| other.hull.contains(p))
    }

    pub fn cluster(&self) -> &str {
        &self.cluster
    }
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn token(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn server_key(s: &str) -> bool {
    KeyPair::from_public_key(s)
        .is_ok_and(|k| k.key_pair_type() == KeyPairType::Server && k.public_key() == s)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Fence {
    scope: Scope,
    name: String,
    listen: u16,
    public_key: String,
    store_id: String,
    store: Stamp,
    // Plain enrollment records stay byte-for-byte compatible. A broker
    // additionally fences the distinct Raft directory in the signed roster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data: Option<Stamp>,
}

impl Fence {
    fn valid(&self) -> bool {
        self.scope.valid()
            && self.scope.hull.contains(&self.listen)
            && identifier(&self.name)
            && self.data != Some(self.store)
            && token(&self.store_id)
            && server_key(&self.public_key)
    }
    fn conflicts(&self, other: &Self) -> bool {
        self.listen == other.listen
            || self.store == other.store
            || self.data == Some(other.store)
            || other.data == Some(self.store)
            || (self.data.is_some() && self.data == other.data)
            || self.public_key == other.public_key
            || self.store_id == other.store_id
            || (self.scope == other.scope && self.name == other.name)
            || (self.scope != other.scope && self.scope.overlaps(&other.scope))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct State {
    version: u32,
    uid: u32,
    directory: Stamp,
    namespace: String,
    // Sorted by listen; unique across this owner's catalog.
    fences: Vec<Fence>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    brokers: std::collections::BTreeMap<String, broker::Installation>,
    // Only an automatically installed catalog reserves store paths. The
    // absence of this table preserves the explicit profile's exact encoding.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    locations: Option<std::collections::BTreeMap<String, String>>,
}

impl State {
    fn load(root: &File, anchor: &Anchor) -> io::Result<Self> {
        private::only_entry(root, Some(OWNER))?;
        let state: Self = private::read(root, OWNER, anchor.uid, MAX_CATALOG)?;
        if state.version != VERSION
            || state.uid != anchor.uid
            || state.directory != anchor.stamp
            || !token(&state.namespace)
            || state.fences.len() > MAX_FENCES
        {
            return Err(err("invalid or foreign owner catalog"));
        }
        for (i, f) in state.fences.iter().enumerate() {
            if !f.valid()
                || state.fences[..i]
                    .last()
                    .is_some_and(|last| last.listen >= f.listen)
                || state.fences[..i].iter().any(|old| old.conflicts(f))
            {
                return Err(err("inconsistent owner catalog fences"));
            }
        }
        state.check_installations()?;
        Ok(state)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    version: u32,
    namespace: String,
    fence: Fence,
    seed: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    genesis: Option<genesis::Record>,
}

impl Stored {
    fn verify(&self, namespace: &str, fence: &Fence) -> io::Result<()> {
        if self.version
            != (if self.genesis.is_some() {
                genesis::STORED_VERSION
            } else {
                VERSION
            })
            || self.namespace != namespace
            || self.fence != *fence
            || !KeyPair::from_seed(&self.seed).is_ok_and(|k| {
                k.public_key() == fence.public_key && k.key_pair_type() == KeyPairType::Server
            })
        {
            return Err(err(
                "private store identity does not match its durable fence",
            ));
        }
        if let Some(g) = &self.genesis {
            g.validate(namespace, fence)?;
        }
        Ok(())
    }
}

/// Only for a trusted cooperating Unix UID. No discovery, locking daemon or
/// app signal handling is provided. No API exposes seed material.
pub struct OwnerCatalog {
    anchor: Anchor,
    namespace: String,
}

/// Live exclusive lease on the existing, fenced *store directory*.
/// Its process must keep this alive before any future use of the identity.
/// The lease does not attest to a bound socket or a direct transport.
pub struct IdentityLease {
    _store: LockedDir,
    store_anchor: Anchor,
    genesis_lock: std::sync::Mutex<()>,
    fence: Fence,
    namespace: String,
}

impl IdentityLease {
    pub fn public_key(&self) -> &str {
        &self.fence.public_key
    }

    pub fn store_id(&self) -> &str {
        &self.fence.store_id
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn listen(&self) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.fence.listen)
    }
}

impl OwnerCatalog {
    /// Explicit new installation, never implicit recovery. Caller creates
    /// a *new empty*, private owner directory on a supported local volume.
    pub fn provision(path: &Path) -> io::Result<Self> {
        Self::install(path, false)
    }

    fn install(path: &Path, managed: bool) -> io::Result<Self> {
        let (anchor, root) = Anchor::capture(path)?;
        let root = LockedDir::exclusive(root)?;
        private::only_entry(&root, None)?;
        let namespace = private::random_id()?;
        let doc = State {
            version: VERSION,
            uid: anchor.uid,
            directory: anchor.stamp,
            namespace: namespace.clone(),
            fences: Vec::new(),
            brokers: Default::default(),
            locations: managed.then(Default::default),
        };
        private::write(&root, OWNER, anchor.uid, &doc, MAX_CATALOG, false)?;
        anchor.open()?;
        Ok(Self { anchor, namespace })
    }

    /// Verify previously persisted installation state. Missing, copied,
    /// unrecognized, corrupt and partially written states never provision.
    /// This is read only apart from a short advisory validation lock.
    pub fn open(path: &Path) -> io::Result<Self> {
        let (anchor, root) = Anchor::capture(path)?;
        let root = LockedDir::exclusive(root)?;
        let state = State::load(&root, &anchor)?;
        anchor.open()?;
        Ok(Self {
            anchor,
            namespace: state.namespace,
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Hold exactly one live lease per fenced local store and endpoint.
    /// A known slot with a missing identity is never automatically retried.
    /// Low-level callers supply a dedicated identity directory. Brokers
    /// use the separate Plan and Lease in the broker module to fence the
    /// data directory as well and retain both locks during activation.
    pub fn claim(
        &self,
        scope: &Scope,
        name: &str,
        endpoint: SocketAddrV4,
        store_path: &Path,
    ) -> io::Result<IdentityLease> {
        self.claim_with_boundary(scope, name, endpoint, store_path, None, || Ok(()))
    }

    fn claim_with_boundary(
        &self,
        scope: &Scope,
        name: &str,
        endpoint: SocketAddrV4,
        store_path: &Path,
        data: Option<&Anchor>,
        after_fence: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<IdentityLease> {
        self.locked()?
            .claim(scope, name, endpoint, store_path, data, after_fence)
    }

    fn locked(&self) -> io::Result<LockedCatalog<'_>> {
        let root = self.anchor.open()?;
        // Global lock order: owner directory, then member store directory.
        // Take a new descriptor on each operation (flock is descriptor scoped).
        let root = LockedDir::exclusive(root)?;
        let state = State::load(&root, &self.anchor)?;
        if state.namespace != self.namespace {
            return Err(err("owner namespace changed"));
        }
        Ok(LockedCatalog {
            catalog: self,
            root,
            state,
        })
    }
}

struct LockedCatalog<'a> {
    catalog: &'a OwnerCatalog,
    root: LockedDir,
    state: State,
}

impl LockedCatalog<'_> {
    fn claim(
        self,
        scope: &Scope,
        name: &str,
        endpoint: SocketAddrV4,
        store_path: &Path,
        disk: Option<&Anchor>,
        after_fence: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<IdentityLease> {
        let Self {
            catalog,
            root,
            mut state,
        } = self;
        let listen = endpoint.port();
        let data = disk.map(|d| d.stamp);
        if state.locations.is_some() && disk.is_none() {
            return Err(err("managed catalogs require a broker disk"));
        }
        if *endpoint.ip() != Ipv4Addr::LOCALHOST
            || !scope.valid()
            || !scope.hull.contains(&listen)
            || !identifier(name)
        {
            return Err(err("not an endpoint in the closed local scope"));
        }
        let (store, owner) = Anchor::capture(store_path)?;
        if store.uid != catalog.anchor.uid
            || store.stamp == catalog.anchor.stamp
            || store.path.starts_with(&catalog.anchor.path)
            || catalog.anchor.path.starts_with(&store.path)
        {
            return Err(err(
                "owner and identity directories must be distinct and nonnested",
            ));
        }
        let found = state.fences.iter().find(|f| f.listen == listen);
        if let Some(f) = found {
            if f.scope != *scope || f.name != name || f.store != store.stamp || f.data != data {
                return Err(err("endpoint already fenced to another scope or store"));
            }
        } else if state.fences.iter().any(|f| {
            f.store == store.stamp
                || (f.scope == *scope && f.name == name)
                || (f.scope != *scope && f.scope.overlaps(scope))
        }) {
            return Err(err(
                "scope, name or identity directory conflicts with a durable fence",
            ));
        }
        let owner = LockedDir::exclusive(owner)?;
        let fence = if let Some(found) = found {
            private::only_entry(&owner, Some(STORE))?;
            let doc: Stored = private::read(&owner, STORE, store.uid, MAX_IDENTITY)?;
            doc.verify(&catalog.namespace, found)?;
            found.clone()
        } else {
            private::only_entry(&owner, None)?;
            if state.fences.len() >= MAX_FENCES {
                return Err(err("owner catalog is full"));
            }
            let key = KeyPair::new_from_raw(KeyPairType::Server, private::entropy()?)
                .map_err(io::Error::other)?;
            let fence = Fence {
                scope: scope.clone(),
                name: name.to_owned(),
                listen,
                public_key: key.public_key(),
                store_id: private::random_id()?,
                store: store.stamp,
                data,
            };
            if state.fences.iter().any(|old| old.conflicts(&fence)) {
                return Err(err("generated private store identity conflicted"));
            }
            if let (Some(locations), Some(disk)) = (&mut state.locations, disk) {
                if locations
                    .insert(broker::location(&disk.path), fence.store_id.clone())
                    .is_some()
                {
                    return Err(err("store location already reserved"));
                }
            }
            state.fences.push(fence.clone());
            state.fences.sort_unstable_by_key(|f| f.listen);
            // Durable owner fence FIRST. Crash or error between the records
            // leaves this address reserved and unavailable, never reusable.
            private::write(&root, OWNER, catalog.anchor.uid, &state, MAX_CATALOG, true)?;
            after_fence()?;
            let doc = Stored {
                version: VERSION,
                namespace: catalog.namespace.clone(),
                fence: fence.clone(),
                seed: key.seed().map_err(io::Error::other)?,
                genesis: None,
            };
            private::write(&owner, STORE, store.uid, &doc, MAX_IDENTITY, false)?;
            fence
        };
        // Verify the requested paths still identify the same opened dirs.
        catalog.anchor.open()?;
        store.open()?;
        Ok(IdentityLease {
            _store: owner,
            store_anchor: store,
            genesis_lock: std::sync::Mutex::new(()),
            fence,
            namespace: catalog.namespace.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn real_child_exit_between_catalog_and_store_renames() {
        use std::{fs, os::unix::fs::DirBuilderExt, process::Command};
        let ports = [34411, 34412, 34413].map(|p| SocketAddrV4::new(Ipv4Addr::LOCALHOST, p));
        let scope = Scope::new("edge", ports).unwrap();
        if let Some(path) = std::env::var_os("NROC_DURABLE_CHILD_ROOT") {
            // Synthetic inherited test fixture, not a server/CLI path.
            let scenario = std::path::PathBuf::from(path);
            let c = OwnerCatalog::open(&scenario.join("catalog")).unwrap();
            let _ =
                c.claim_with_boundary(&scope, "A", ports[0], &scenario.join("store"), None, || {
                    // Real process exit, without Rust destructors.
                    std::process::exit(31);
                });
            panic!("child never reached the after-fsync boundary");
        }
        let work = tempfile::tempdir().unwrap();
        let root = work.path().join("catalog");
        let store = work.path().join("store");
        for path in [&root, &store] {
            fs::DirBuilder::new().mode(0o700).create(path).unwrap();
        }
        OwnerCatalog::provision(&root).unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::real_child_exit_between_catalog_and_store_renames",
            ])
            .env("NROC_DURABLE_CHILD_ROOT", work.path())
            .output()
            .unwrap();
        assert_eq!(status.status.code(), Some(31));
        assert_eq!(fs::read_dir(&store).unwrap().count(), 0);
        let c = OwnerCatalog::open(&root).unwrap();
        let e = c.claim(&scope, "A", ports[0], &store).err().unwrap();
        assert!(e.to_string().contains("durable owner state is missing"));
    }

    #[test]
    fn interruption_after_durable_fence_never_reissues_identity() {
        let work = tempfile::tempdir().unwrap();
        let root = work.path().join("catalog");
        let store = work.path().join("store");
        let replacement = work.path().join("replacement");
        for path in [&root, &store, &replacement] {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new().mode(0o700).create(path).unwrap();
        }
        let c = OwnerCatalog::provision(&root).unwrap();
        let sockets = [34401, 34402, 34403].map(|p| SocketAddrV4::new(Ipv4Addr::LOCALHOST, p));
        let scope = Scope::new("edge", sockets).unwrap();
        let error = c
            .claim_with_boundary(&scope, "A", sockets[0], &store, None, || {
                Err(io::Error::other("synthetic stop after catalog fsync"))
            })
            .err()
            .unwrap();
        assert_eq!(error.to_string(), "synthetic stop after catalog fsync");
        assert_eq!(std::fs::read_dir(&store).unwrap().count(), 0);
        let old_bytes = std::fs::read(root.join(OWNER)).unwrap();
        drop(c);
        let reopened = OwnerCatalog::open(&root).unwrap();
        let missing = reopened
            .claim(&scope, "A", sockets[0], &store)
            .err()
            .unwrap();
        assert!(missing
            .to_string()
            .contains("durable owner state is missing"));
        let rejected = reopened
            .claim(&scope, "A", sockets[0], &replacement)
            .err()
            .unwrap();
        assert!(rejected.to_string().contains("already fenced"));
        assert_eq!(std::fs::read(root.join(OWNER)).unwrap(), old_bytes);
        assert_eq!(std::fs::read_dir(&replacement).unwrap().count(), 0);
    }
}
