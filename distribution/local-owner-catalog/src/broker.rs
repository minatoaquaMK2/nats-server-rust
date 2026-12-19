// SPDX-License-Identifier: Apache-2.0
//! Owner-local broker admission. A member holds its identity and
//! data locks continuously from Core startup through the last Raft write.
use crate::{
    enrollment, err, genesis::MembershipEvidence, private, Anchor, Fence, IdentityLease, KeyPair,
    LockedDir, OwnerCatalog, Scope, State, Stored, MAX_CATALOG, MAX_IDENTITY, OWNER, STORE,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

#[cfg(test)]
use std::os::unix::fs::DirBuilderExt;

mod managed;

#[cfg(test)]
mod managed_tests;
#[cfg(test)]
mod tests;

/// Outside the data and identity directories. This is a durable record of
/// *installation*, not a lease, election result, or peer liveness indicator.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Installation {
    roster: String,
    started: bool,
}

impl State {
    pub(super) fn check_installations(&self) -> io::Result<()> {
        if let Some(locations) = &self.locations {
            let reserved = locations
                .values()
                .collect::<std::collections::BTreeSet<_>>();
            if locations.len() != self.fences.len()
                || locations.keys().any(|key| !crate::token(key))
                || self
                    .fences
                    .iter()
                    .any(|f| f.data.is_none() || !reserved.contains(&f.store_id))
            {
                return Err(err("inconsistent managed store reservations"));
            }
        }
        for (id, installation) in &self.brokers {
            if !crate::token(&installation.roster)
                || !self
                    .fences
                    .iter()
                    .any(|f| &f.store_id == id && f.data.is_some())
            {
                return Err(err("unrecognized broker installation"));
            }
        }
        Ok(())
    }

    fn started(&self, f: &Fence) -> bool {
        self.brokers.get(&f.store_id).is_some_and(|i| i.started)
    }
}

// A reservation prevents reusing the same path after loss, even if all
// three locators change. A matching path alone never grants an identity.
pub(super) fn location(data: &Path) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(data.as_os_str().as_encoded_bytes()))
}

fn check_disk(
    data: &Anchor,
    directory: &File,
    started: Option<&str>,
    internal: bool,
) -> io::Result<()> {
    data.open()?;
    let marker = internal.then_some(managed::ROOT);
    if let Some(public) = started {
        crate::publication::inspect(directory, public, marker)?;
        let meta = fs::symlink_metadata(data.path.join("raft.full"))?;
        if !meta.is_file()
            || meta.uid() != data.uid
            || meta.nlink() != 1
            || meta.mode() & 0o7777 != 0o600
        {
            return Err(err("expected one private original Raft image"));
        }
    } else {
        private::only_entry(directory, marker)?;
    }
    Ok(())
}

enum Source {
    Explicit(Arc<OwnerCatalog>),
    Managed {
        home: Anchor,
        observed: Option<Arc<OwnerCatalog>>,
    },
}

#[derive(PartialEq, Eq)]
struct Original {
    fence: Fence,
    // A started disk must match this certified group and voter on reopen.
    image: Option<(String, u64)>,
}

pub struct Plan {
    source: Source,
    scope: Scope,
    name: String,
    route: SocketAddrV4,
    parent: Anchor,
    data: PathBuf,
    identity: PathBuf,
    original: Option<Original>,
}

pub struct Lease {
    owner: Arc<OwnerCatalog>,
    identity: IdentityLease,
    data: Anchor,
    lock: LockedDir,
    internal: bool,
}

fn exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn sibling(data: &Path) -> io::Result<PathBuf> {
    let mut name = data
        .file_name()
        .ok_or_else(|| err("missing store name"))?
        .to_owned();
    name.push(".r3.identity");
    Ok(data.with_file_name(name))
}

impl Plan {
    /// An explicit owner must already exist. Never interpret a failed
    /// explicit inspection as a request for automatic installation.
    pub fn inspect(
        root: &Path,
        scope: Scope,
        name: &str,
        route: SocketAddrV4,
        data: &Path,
    ) -> io::Result<Self> {
        let owner = Arc::new(OwnerCatalog::open(root)?);
        Self::preflight(Source::Explicit(owner), scope, name, route, data)
    }

    /// Read-only, including on an entirely new home. Only claim may install.
    pub fn inspect_default(
        home: &Path,
        scope: Scope,
        name: &str,
        route: SocketAddrV4,
        data: &Path,
    ) -> io::Result<Self> {
        let (home, dir) = Anchor::parent(home)?;
        let lock = LockedDir::exclusive(dir)?;
        let observed = managed::discover(&home, &lock)?.map(Arc::new);
        Self::preflight(Source::Managed { home, observed }, scope, name, route, data)
    }

    fn preflight(
        source: Source,
        scope: Scope,
        name: &str,
        route: SocketAddrV4,
        data: &Path,
    ) -> io::Result<Self> {
        let path = data.parent().ok_or_else(|| err("missing store parent"))?;
        let filename = data.file_name().ok_or_else(|| err("missing store name"))?;
        let (parent, identity) = match &source {
            Source::Explicit(owner) => {
                let identity = sibling(data)?;
                if [data, &identity]
                    .iter()
                    .any(|d| d.starts_with(&owner.anchor.path) || owner.anchor.path.starts_with(d))
                {
                    return Err(err("overlapping private directories"));
                }
                (Anchor::capture(path)?.0, identity)
            }
            Source::Managed { home, .. } => {
                if managed::overlaps(&home.path, data) {
                    return Err(err("store overlaps automatic owner installation"));
                }
                (Anchor::parent(path)?.0, data.join(managed::ROOT))
            }
        };
        if !scope.hull.contains(&route.port())
            || *route.ip() != Ipv4Addr::LOCALHOST
            || !crate::identifier(name)
            || data.as_os_str() != parent.path.join(filename).as_os_str()
        {
            return Err(err("invalid local broker deployment"));
        }
        let mut plan = Self {
            source,
            scope,
            name: name.into(),
            route,
            parent,
            data: data.into(),
            identity,
            original: None,
        };
        let owner = match &plan.source {
            Source::Explicit(owner) => Some(owner),
            Source::Managed { observed, .. } => observed.as_ref(),
        };
        let catalog = owner.map(|o| o.locked()).transpose()?;
        plan.original = plan.inspect_slot(catalog.as_ref().map(|c| &c.state))?;
        drop(catalog);
        Ok(plan)
    }

    /// The actual Raft backend validates the image format and committed
    /// prefix. This only supplies expectations derived from signed history.
    pub fn expected_image(&self) -> Option<(&Path, &str, u64)> {
        let (roster, voter) = self.original.as_ref()?.image.as_ref()?;
        Some((&self.data, roster, *voter))
    }

    fn inspect_slot(&self, state: Option<&State>) -> io::Result<Option<Original>> {
        let internal = matches!(self.source, Source::Managed { .. });
        let fences = state.map_or(&[][..], |s| s.fences.as_slice());
        if fences
            .iter()
            .any(|f| f.store == self.parent.stamp || f.data == Some(self.parent.stamp))
        {
            return Err(err("store parent is a reserved member directory"));
        }
        if (internal && exists(&sibling(&self.data)?)?)
            || fences
                .iter()
                .any(|f| f.scope == self.scope && f.data.is_none())
        {
            return Err(err("ambiguous identity or deployment mode"));
        }
        let existing = state.and_then(|s| {
            s.fences
                .iter()
                .find(|f| f.listen == self.route.port())
                .map(|f| (s, f))
        });
        if let Some(s) = state {
            if s.locations.is_some() != internal {
                return Err(err("owner catalog belongs to another deployment mode"));
            }
            if let Some(locations) = &s.locations {
                if locations.get(&location(&self.data)) != existing.map(|(_, f)| &f.store_id) {
                    return Err(err("managed store reservation changed"));
                }
            }
        }
        let Some((state, f)) = existing else {
            if fences.iter().any(|f| {
                (f.scope != self.scope && f.scope.overlaps(&self.scope))
                    || (f.scope == self.scope && f.name == self.name)
            }) || (!internal && exists(&self.identity)?)
            {
                return Err(err("conflicting scope or unrecognized broker identity"));
            }
            if exists(&self.data)? {
                if internal {
                    return Err(err("unrecognized store cannot start a new identity"));
                }
                let (disk, folder) = Anchor::capture(&self.data)?;
                if fences
                    .iter()
                    .any(|f| f.store == disk.stamp || f.data == Some(disk.stamp))
                {
                    return Err(err("directory already reserved by another member"));
                }
                private::only_entry(&folder, None)?;
            }
            return Ok(None);
        };
        let (id, folder) = Anchor::capture(&self.identity)?;
        let (disk, image) = Anchor::capture(&self.data)?;
        if f.name != self.name
            || f.scope != self.scope
            || f.store != id.stamp
            || f.data != Some(disk.stamp)
        {
            return Err(err("local deployment or data directory changed"));
        }
        private::only_entry(&folder, Some(STORE))?;
        let doc: Stored = private::read(&folder, STORE, id.uid, MAX_IDENTITY)?;
        doc.verify(&state.namespace, f)?;
        let mut expected = None;
        if let Some(install) = state.brokers.get(&f.store_id) {
            let genesis = doc
                .genesis
                .ok_or_else(|| err("missing installed founding record"))?;
            let proof = genesis
                .certified
                .ok_or_else(|| err("missing installed founding certificate"))?;
            if proof[0].roster_id() != install.roster
                || !fences
                    .iter()
                    .filter(|m| m.scope == self.scope)
                    .eq(genesis.members.iter())
            {
                return Err(err("foreign installed roster"));
            }
            if install.started {
                let voter = 1 + genesis.members.iter().filter(|m| m.name < f.name).count() as u64;
                expected = Some((install.roster.clone(), voter));
            }
        }
        check_disk(
            &disk,
            &image,
            expected.as_ref().map(|_| f.public_key.as_str()),
            internal,
        )?;
        Ok(Some(Original {
            fence: f.clone(),
            image: expected,
        }))
    }

    /// Only after both sockets are reserved. The home lock serializes first
    /// installs; the short catalog lock spans revalidation and both creates.
    /// No directory is created while waiting for a busy catalog.
    pub fn claim(&self) -> io::Result<Lease> {
        let parent = self.parent.open()?;
        match &self.source {
            Source::Explicit(owner) => self.claim_under(owner.clone(), &parent, false),
            Source::Managed { home, observed } => {
                let lock = LockedDir::exclusive(home.open()?)?;
                let current = managed::discover(home, &lock)?;
                let owner = match (observed, current) {
                    (None, None) => {
                        self.inspect_slot(None)?;
                        managed::install(home, &lock)?
                    }
                    (None, Some(now)) => now, // another first member installed it
                    (Some(old), Some(now))
                        if old.namespace == now.namespace
                            && old.anchor.stamp == now.anchor.stamp =>
                    {
                        now
                    }
                    _ => return Err(err("owner changed since preflight")),
                };
                self.claim_under(Arc::new(owner), &parent, true)
            }
        }
    }

    fn claim_under(
        &self,
        owner: Arc<OwnerCatalog>,
        parent: &File,
        internal: bool,
    ) -> io::Result<Lease> {
        let catalog = owner.locked()?;
        if self.inspect_slot(Some(&catalog.state))? != self.original {
            return Err(err("member changed since preflight"));
        }
        if self.original.is_none() && (internal || !exists(&self.data)?) {
            rustix::fs::mkdirat(
                parent,
                self.data.file_name().unwrap(),
                rustix::fs::Mode::RWXU,
            )?;
        }
        let (data, folder) = Anchor::capture(&self.data)?;
        let lock = LockedDir::exclusive(folder)?;
        if self.original.is_none() {
            private::only_entry(&lock, None)?;
            let location = if internal { &*lock } else { parent };
            rustix::fs::mkdirat(
                location,
                self.identity.file_name().unwrap(),
                rustix::fs::Mode::RWXU,
            )?;
            if internal {
                lock.sync_all()?;
            }
            parent.sync_all()?;
        }
        let identity = catalog.claim(
            &self.scope,
            &self.name,
            self.route,
            &self.identity,
            Some(&data),
            || Ok(()),
        )?;
        data.open()?;
        self.parent.open()?;
        Ok(Lease {
            owner,
            identity,
            data,
            lock,
            internal,
        })
    }
}

impl Lease {
    pub fn owner(&self) -> &OwnerCatalog {
        &self.owner
    }
    pub fn identity(&self) -> &IdentityLease {
        &self.identity
    }

    /// Keep the descriptor borrowed until all enrollment threads have joined.
    /// Each attempt is bounded. Only the CLI owns the retry lifetime and can
    /// cancel it at any time. No Raft or broker code runs in these threads.
    pub fn await_activation(
        self,
        listener: &TcpListener,
        stop: &AtomicBool,
    ) -> io::Result<Option<Activation>> {
        if listener.local_addr()? != self.identity.listen().into() {
            return Err(err("route listener and locked identity differ"));
        }
        while !stop.load(Ordering::Acquire) {
            match self.step(listener, stop) {
                Ok(Some((evidence, fresh, key))) => {
                    return Ok(Some(Activation {
                        lease: self,
                        evidence,
                        key,
                        fresh,
                    }));
                }
                Ok(None) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }
            thread::sleep(Duration::from_millis(25));
        }
        Ok(None)
    }

    fn step(
        &self,
        listener: &TcpListener,
        stop: &AtomicBool,
    ) -> io::Result<Option<(MembershipEvidence, bool, KeyPair)>> {
        let (owner, member) = (self.owner(), self.identity());
        if let Some(evidence) = owner.certified_members(member)? {
            if let Some((fresh, key)) = self.install(&evidence)? {
                return Ok(Some((evidence, fresh, key)));
            }
            // A certified member still serves disconnected originals until
            // all three installations are durable. An incomplete network
            // exchange can be retried without discarding any local record.
            let _ = enrollment::serve_recovery(
                owner,
                member,
                listener,
                stop,
                Duration::from_millis(500),
            );
        } else {
            let peers = self.recovery_sources()?;
            if peers.is_empty() {
                let _ = enrollment::enroll(owner, member, listener, stop, Duration::from_secs(3));
            } else {
                for peer in peers {
                    if enrollment::recover(
                        owner,
                        member,
                        listener,
                        peer,
                        stop,
                        Duration::from_millis(750),
                    )
                    .is_ok()
                    {
                        break;
                    }
                }
            }
        }
        Ok(None)
    }

    // If everyone only promised, retry the original all-to-all handshake.
    // Sending recovery requests to each other first would poison all three
    // enrollment accept queues. Installation entries are only routing hints:
    // recover() still checks the signed transcript, roster and all promises.
    fn recovery_sources(&self) -> io::Result<Vec<SocketAddrV4>> {
        check_disk(&self.data, &self.lock, None, self.internal)?;
        let root = LockedDir::exclusive(self.owner.anchor.open()?)?;
        let state = State::load(&root, &self.owner.anchor)?;
        let fence = &self.identity.fence;
        if state.namespace != self.owner.namespace()
            || !state.fences.contains(fence)
            || state.brokers.contains_key(&fence.store_id)
        {
            return Err(err("changed identity or missing installed certificate"));
        }
        let sources: Vec<_> = state
            .fences
            .iter()
            .filter(|f| f.scope == fence.scope && state.brokers.contains_key(&f.store_id))
            .map(|f| SocketAddrV4::new(Ipv4Addr::LOCALHOST, f.listen))
            .collect();
        if !sources.is_empty() {
            let _guard = self.identity.genesis_guard()?;
            if self.identity.genesis_document()?.1.genesis.is_none() {
                return Err(err("missing original founding promise"));
            }
        }
        Ok(sources)
    }

    /// Record only this lease's independently verified installation. Keep
    /// serving recovery until every original has persisted the same proof.
    /// Subsequent restarts can replay with zero peers. The journal is never
    /// consulted to decide whether a read or write can complete.
    fn install(&self, evidence: &MembershipEvidence) -> io::Result<Option<(bool, KeyPair)>> {
        let root = LockedDir::exclusive(self.owner.anchor.open()?)?;
        let mut state = State::load(&root, &self.owner.anchor)?;
        let _guard = self.identity.genesis_guard()?;
        self.identity.store_anchor.open()?;
        let (_, doc) = self.identity.genesis_document()?;
        let record = doc
            .genesis
            .ok_or_else(|| err("missing local founding record"))?;
        if self.owner.namespace() != state.namespace
            || !state
                .fences
                .iter()
                .filter(|f| f.scope == self.identity.fence.scope)
                .eq(record.members.iter())
            || record.members.iter().any(|f| f.data.is_none())
            || record.certified.as_ref() != Some(evidence.certificate().promises())
        {
            return Err(err("broker roster or installation changed"));
        }
        let roster = evidence.certificate().roster_id();
        let id = self.identity.store_id();
        let fresh = !state.started(&self.identity.fence);
        check_disk(
            &self.data,
            &self.lock,
            (!fresh).then_some(self.identity.public_key()),
            self.internal,
        )?;
        let first = !state.brokers.contains_key(id);
        let mut complete = true;
        for f in &record.members {
            if let Some(install) = state.brokers.get(&f.store_id) {
                if install.roster != roster {
                    return Err(err("different broker roster already installed"));
                }
            } else if f.store_id != id {
                complete = false;
            }
        }
        if !fresh && !complete {
            return Err(err("lost broker installation journal"));
        }
        if first || (complete && fresh) {
            // Burn the first-start permission before any Raft file creation.
            // A crash after this sync can never authorize a replacement disk.
            state.brokers.insert(
                id.into(),
                Installation {
                    roster: roster.into(),
                    started: complete,
                },
            );
            private::write(
                &root,
                OWNER,
                self.owner.anchor.uid,
                &state,
                MAX_CATALOG,
                true,
            )?;
        }
        root.sync_all()?;
        if !complete {
            return Ok(None);
        }
        let key = KeyPair::from_seed(&doc.seed).map_err(|_| err("invalid local server key"))?;
        Ok(Some((fresh, key)))
    }
}

/// Opaque authorization for a locked local disk and route signer. It does
/// not imply a running Raft service, a current leader, or a live quorum.
pub struct Activation {
    lease: Lease,
    evidence: MembershipEvidence,
    key: KeyPair,
    fresh: bool,
}

impl Activation {
    pub fn evidence(&self) -> &MembershipEvidence {
        &self.evidence
    }
    pub fn cluster(&self) -> &str {
        self.lease.identity.fence.scope.cluster()
    }
    pub fn public_key(&self) -> &str {
        self.lease.identity.public_key()
    }
    pub fn sign_control(&self, digest: &[u8; 32]) -> io::Result<Vec<u8>> {
        self.key
            .sign(digest)
            .map_err(|_| err("cannot sign control digest"))
    }
    pub fn fresh(&self) -> bool {
        self.fresh
    }
    /// A managed store contains its original private identity before the
    /// first image. No other pre-existing entry is permitted.
    pub fn check_fresh(&self) -> io::Result<()> {
        if !self.fresh {
            return Err(err("first-start permission already consumed"));
        }
        self.lease.identity.store_anchor.open()?;
        check_disk(
            &self.lease.data,
            &self.lease.lock,
            None,
            self.lease.internal,
        )
    }
    /// Publish an update to an already initialized local voter disk.
    pub fn replace_image(&self, parts: [&[u8]; 4]) -> io::Result<bool> {
        let marker = self.lease.internal.then_some(managed::ROOT);
        crate::publication::replace(&self.lease.lock, &self.key, marker, parts)
    }
    pub fn directory(&self) -> &File {
        &self.lease.lock
    }
    pub fn path(&self) -> io::Result<&Path> {
        self.lease.data.open()?;
        Ok(&self.lease.data.path)
    }
}
