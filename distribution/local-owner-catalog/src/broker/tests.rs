// SPDX-License-Identifier: Apache-2.0
//! Exercise claim, recovery selection and durable installation directly.
use super::*;
use crate::{attestation::DirectSession, genesis::Promise};
use std::{net::TcpStream, os::unix::fs::OpenOptionsExt};

struct Group {
    root: tempfile::TempDir,
    listeners: [TcpListener; 3],
    routes: [SocketAddrV4; 3],
}

impl Group {
    fn new() -> Self {
        let group = Self::uninstalled();
        OwnerCatalog::provision(&group.root.path().join("owner")).unwrap();
        group
    }

    fn uninstalled() -> Self {
        let root = tempfile::tempdir().unwrap();
        for name in ["owner", "A", "B", "C"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(root.path().join(name))
                .unwrap();
        }
        let listeners = [(); 3].map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
        let routes = listeners
            .each_ref()
            .map(|s| SocketAddrV4::new(Ipv4Addr::LOCALHOST, s.local_addr().unwrap().port()));
        Self {
            root,
            listeners,
            routes,
        }
    }

    fn plan(&self, i: usize) -> io::Result<Plan> {
        let name = ["A", "B", "C"][i];
        Plan::inspect(
            &self.root.path().join("owner"),
            Scope::new("triple", self.routes)?,
            name,
            self.routes[i],
            &self.root.path().join(name).join("store"),
        )
    }

    fn claim(&self, i: usize) -> Lease {
        self.plan(i).unwrap().claim().unwrap()
    }

    // The test supplies two direct witnesses per node. There is no broker,
    // peer-discovery loop, test certificate constructor or elapsed-time guess.
    fn promises(&self, leases: &[Lease; 3]) -> [Promise; 3] {
        [0, 1, 2].map(|i| {
            let pairs = [(i + 1) % 3, (i + 2) % 3].map(|j| {
                let out = TcpStream::connect(self.routes[j]).unwrap();
                (j, out, self.listeners[j].accept().unwrap().0)
            });
            let proofs = pairs.each_ref().map(|(j, out, incoming)| {
                let mut first = DirectSession::start(
                    leases[i].owner(),
                    leases[i].identity(),
                    &self.listeners[i],
                    out,
                    self.routes[*j],
                )
                .unwrap();
                let mut second = DirectSession::start(
                    leases[*j].owner(),
                    leases[*j].identity(),
                    &self.listeners[*j],
                    incoming,
                    self.routes[i],
                )
                .unwrap();
                let one = first.respond(second.hello()).unwrap();
                let two = second.respond(first.hello()).unwrap();
                second.verify(one).unwrap();
                first.verify(two).unwrap()
            });
            leases[i].identity().promise_genesis(proofs).unwrap()
        })
    }
}

#[test]
fn managed_replay_requires_three_installations_and_the_original_voter() {
    let g = Group::uninstalled();
    // Deliberately disagree with the array order. The voter number comes
    // from the verified roster ordered by name, never from the seed array.
    let names = ["Z", "A", "M"];
    let plan = |i: usize| {
        let mut seeds = g.routes;
        seeds.rotate_left(i);
        Plan::inspect_default(
            &g.root.path().join("owner"),
            Scope::new("triple", seeds).unwrap(),
            names[i],
            g.routes[i],
            &g.root.path().join(["A", "B", "C"][i]).join("store"),
        )
    };
    let leases = [0, 1, 2].map(|i| plan(i).unwrap().claim().unwrap());
    let promises = g.promises(&leases);
    let cert = leases[0]
        .identity()
        .certify_genesis(promises.clone())
        .unwrap();
    let proof = leases[0]
        .owner()
        .certified_members(leases[0].identity())
        .unwrap()
        .unwrap();
    assert!(leases[0].install(&proof).unwrap().is_none());
    for lease in &leases[1..] {
        lease
            .owner()
            .install_recovery(lease.identity(), promises.clone())
            .unwrap();
    }
    assert!(leases[1].install(&proof).unwrap().is_none());
    assert!(plan(0).unwrap().expected_image().is_none());
    let [a, b, c] = leases;
    let stop = AtomicBool::new(false);
    let mut activations = Vec::new();
    for (i, lease) in [(2, c), (1, b), (0, a)] {
        let activation = lease
            .await_activation(&g.listeners[i], &stop)
            .unwrap()
            .unwrap();
        activation.check_fresh().unwrap();
        assert!(
            plan(i).is_err(),
            "missing image after first-start consumption"
        );
        // The catalog checks file ownership and shape. The backend's
        // separate image tests verify content, voter and committed prefix.
        let image = activation.path().unwrap().join("raft.full");
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(image)
            .unwrap();
        assert!(activation.check_fresh().is_err());
        let recovery = plan(i).unwrap();
        let (path, roster, voter) = recovery.expected_image().unwrap();
        assert_eq!(path, activation.path().unwrap());
        assert_eq!(roster, cert.roster_id());
        assert_eq!(voter, [3, 1, 2][i]);
        assert!(recovery.claim().is_err(), "live disk lock lost");
        activations.push(activation);
    }
    drop(activations);
    for (i, listener) in g.listeners.iter().enumerate() {
        let resume = plan(i).unwrap().claim().unwrap();
        let original = resume.await_activation(listener, &stop).unwrap().unwrap();
        assert!(!original.fresh());
        assert!(original.check_fresh().is_err());
    }
}

#[test]
fn inspection_is_read_only_and_cancelled_wait_preserves_claim() {
    let g = Group::new();
    let catalog = g.root.path().join("owner").join(OWNER);
    let original = fs::read(&catalog).unwrap();
    let plan = g.plan(0).unwrap();
    assert!(!plan.data.exists() && !plan.identity.exists());
    assert_eq!(fs::read(&catalog).unwrap(), original);
    let lease = plan.claim().unwrap();
    let key = lease.identity().public_key().to_owned();
    let claimed = fs::read(&catalog).unwrap();
    let identity = fs::read(plan.identity.join(STORE)).unwrap();
    assert!(g.plan(0).unwrap().claim().is_err());
    let stop = AtomicBool::new(true);
    assert!(lease
        .await_activation(&g.listeners[0], &stop)
        .unwrap()
        .is_none());
    assert_eq!(fs::read(&catalog).unwrap(), claimed);
    assert_eq!(fs::read(plan.identity.join(STORE)).unwrap(), identity);
    let resumed = g.claim(0);
    assert_eq!(resumed.identity().public_key(), key);
    assert!(resumed.await_activation(&g.listeners[1], &stop).is_err());
    assert!(fs::read_dir(plan.data).unwrap().next().is_none());
}

#[test]
fn preflight_rejects_replacements_even_while_the_original_disk_is_empty() {
    let g = Group::new();
    let a = g.plan(0).unwrap();
    drop(a.claim().unwrap());
    let saved = g.root.path().join("saved");
    for dir in [&a.data, &a.identity] {
        fs::rename(dir, &saved).unwrap();
        fs::DirBuilder::new().mode(0o700).create(dir).unwrap();
        assert!(g.plan(0).is_err());
        assert!(fs::read_dir(dir).unwrap().next().is_none());
        fs::remove_dir(dir).unwrap();
        fs::rename(&saved, dir).unwrap();
    }
    fs::rename(&a.identity, &saved).unwrap();
    assert!(Plan::inspect(
        &g.root.path().join("owner"),
        a.scope,
        "B",
        g.routes[1],
        &a.data
    )
    .is_err());
    assert!(!a.identity.exists());
}

#[test]
fn promises_then_one_certificate_then_three_installations_are_distinct_states() {
    let g = Group::new();
    let leases = [0, 1, 2].map(|i| g.claim(i));
    let promises = g.promises(&leases);
    let [a, b, c] = leases;
    for lease in [&a, &b, &c] {
        assert!(lease.recovery_sources().unwrap().is_empty());
        assert!(lease
            .owner()
            .certified_members(lease.identity())
            .unwrap()
            .is_none());
    }
    let cert = a.identity().certify_genesis(promises.clone()).unwrap();
    let proof = a.owner().certified_members(a.identity()).unwrap().unwrap();
    assert_eq!(proof.certificate(), &cert);
    assert!(a.install(&proof).unwrap().is_none());
    assert!(a.install(&proof).unwrap().is_none());
    assert_eq!(b.recovery_sources().unwrap(), [g.routes[0]]);
    // Even an authentic record from A cannot install B before B has saved it.
    assert!(b.install(&proof).is_err());
    b.owner()
        .install_recovery(b.identity(), promises.clone())
        .unwrap();
    let recovered = b.owner().certified_members(b.identity()).unwrap().unwrap();
    assert_eq!(proof, recovered);
    assert!(b.install(&recovered).unwrap().is_none());
    let mut sources = [g.routes[0], g.routes[1]];
    sources.sort();
    assert_eq!(c.recovery_sources().unwrap(), sources);
    assert!(a.install(&proof).unwrap().is_none());
    c.owner().install_recovery(c.identity(), promises).unwrap();
    let (fresh, key) = c.install(&proof).unwrap().unwrap();
    assert!(fresh);
    assert_eq!(key.public_key(), c.identity().public_key());
    // Crashing after consuming the first-start permit but before writing
    // the first Raft image must not grant another fresh start.
    assert!(c.install(&proof).is_err());
    drop(c);
    assert!(g.plan(2).is_err());
    let data = a.data.path.clone();
    let identity = a.identity.store_anchor.path.clone();
    let signer = a.identity().public_key().to_owned();
    let activation = a
        .await_activation(&g.listeners[0], &AtomicBool::new(false))
        .unwrap()
        .unwrap();
    assert!(activation.fresh());
    assert_eq!(activation.evidence(), &proof);
    let signature = activation.sign_control(&[9; 32]).unwrap();
    let key = KeyPair::from_public_key(&signer).unwrap();
    key.verify(&[9; 32], &signature).unwrap();
    assert!(key.verify(&[8; 32], &signature).is_err());
    for path in [&data, &identity] {
        assert!(matches!(LockedDir::exclusive(File::open(path).unwrap()),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    }
    assert!(fs::read_dir(&data).unwrap().next().is_none());
    drop(activation);
    for path in [&data, &identity] {
        assert!(LockedDir::exclusive(File::open(path).unwrap()).is_ok());
    }
}
