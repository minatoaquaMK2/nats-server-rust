// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{attestation::DirectSession, OwnerCatalog, Scope};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    os::unix::fs::DirBuilderExt,
    path::Path,
};

struct Lab {
    owner: OwnerCatalog,
    nodes: [IdentityLease; 3],
    listeners: [TcpListener; 3],
}
fn claim(owner: &OwnerCatalog, path: &Path, addrs: [SocketAddrV4; 3]) -> [IdentityLease; 3] {
    let scope = Scope::new(&"x".repeat(64), addrs).unwrap();
    [0, 1, 2].map(|i| {
        owner
            .claim(
                &scope,
                &i.to_string().repeat(64),
                addrs[i],
                &path.join(i.to_string()),
            )
            .unwrap()
    })
}
impl Lab {
    fn new(path: &Path) -> Self {
        for sub in ["owner", "0", "1", "2"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(path.join(sub))
                .unwrap();
        }
        let owner = OwnerCatalog::provision(&path.join("owner")).unwrap();
        let listeners = [0; 3].map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
        let ports = listeners
            .each_ref()
            .map(|l| SocketAddrV4::new(Ipv4Addr::LOCALHOST, l.local_addr().unwrap().port()));
        let nodes = claim(&owner, path, ports);
        Self {
            owner,
            nodes,
            listeners,
        }
    }
    fn pair(&self, to: usize) -> (TcpStream, TcpStream) {
        let tx = TcpStream::connect(self.nodes[to].listen()).unwrap();
        (tx, self.listeners[to].accept().unwrap().0)
    }
    fn witness<'a>(
        &'a self,
        from: usize,
        to: usize,
        pair: &'a (TcpStream, TcpStream),
    ) -> DirectWitness<'a> {
        let mut a = DirectSession::start(
            &self.owner,
            &self.nodes[from],
            &self.listeners[from],
            &pair.0,
            self.nodes[to].listen(),
        )
        .unwrap();
        let mut b = DirectSession::start(
            &self.owner,
            &self.nodes[to],
            &self.listeners[to],
            &pair.1,
            self.nodes[from].listen(),
        )
        .unwrap();
        let ap = a.respond(b.hello()).unwrap();
        let bp = b.respond(a.hello()).unwrap();
        b.verify(ap).unwrap();
        a.verify(bp).unwrap()
    }
    fn promise(&self, i: usize, j: usize, k: usize) -> io::Result<Promise> {
        let one = self.pair(j);
        let two = self.pair(k);
        self.nodes[i].promise_genesis([self.witness(i, j, &one), self.witness(i, k, &two)])
    }
}

#[test]
fn all_orders_match_and_exact_certificate_survives_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    let n = &lab.nodes;
    let a = lab.promise(0, 1, 2).unwrap();
    let b = lab.promise(1, 2, 0).unwrap();
    assert!(n[2]
        .certify_genesis([a.clone(), b.clone(), b.clone()])
        .is_err());
    assert!(n[2].genesis_certificate().unwrap().is_none());
    let c = lab.promise(2, 0, 1).unwrap();
    assert_eq!(a.roster_id(), b.roster_id());
    assert_eq!(a, lab.promise(0, 2, 1).unwrap());
    let p = [a, b, c];
    let bytes = serde_json::to_vec(&p).unwrap();
    let p: [Promise; 3] = serde_json::from_slice(&bytes).unwrap();
    let mut bad = p.clone();
    bad[1].signature[0] ^= 1;
    assert!(n[0].certify_genesis(bad).is_err());
    assert!(n[0]
        .certify_genesis([p[0].clone(), p[1].clone(), p[1].clone()])
        .is_err());
    assert!(n[0].genesis_certificate().unwrap().is_none());
    let cert = n[0].certify_genesis(p.clone()).unwrap();
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        assert_eq!(
            cert,
            n[order[0]]
                .certify_genesis(order.map(|i| p[i].clone()))
                .unwrap()
        );
    }
    let ports = n.each_ref().map(IdentityLease::listen);
    drop(lab);
    let owner = OwnerCatalog::open(&tmp.path().join("owner")).unwrap();
    for node in claim(&owner, tmp.path(), ports) {
        assert_eq!(node.genesis_certificate().unwrap().as_ref(), Some(&cert));
    }
}

#[test]
fn duplicate_witness_and_changed_incarnation_never_replace_a_promise() {
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    let local = &lab.nodes[0];
    let disk = tmp.path().join("0").join(STORE);
    let before = fs::read(&disk).unwrap();
    assert!(lab.promise(0, 1, 1).is_err());
    assert_eq!(fs::read(&disk).unwrap(), before);
    lab.promise(0, 1, 2).unwrap();
    // Synthetic earlier incarnation of a peer, with the same address and key.
    // Keep the durable local promise structurally valid to test the conflict path.
    let (uid, mut doc) = local.genesis_document().unwrap();
    let peer = doc
        .genesis
        .as_mut()
        .unwrap()
        .members
        .iter_mut()
        .find(|m| m.listen != local.fence.listen)
        .unwrap();
    peer.store_id = private::random_id().unwrap();
    doc.verify(local.namespace(), &local.fence).unwrap();
    private::write(&local._store, STORE, uid, &doc, MAX_IDENTITY, true).unwrap();
    let durable = fs::read(&disk).unwrap();
    let ports = lab.nodes.each_ref().map(IdentityLease::listen);
    let Lab {
        owner,
        nodes,
        listeners,
    } = lab;
    drop(nodes);
    let nodes = claim(&owner, tmp.path(), ports);
    let cold = Lab {
        owner,
        nodes,
        listeners,
    };
    let e = cold.promise(0, 2, 1).unwrap_err();
    assert!(e.to_string().contains("conflicting founding promise"));
    assert_eq!(fs::read(&disk).unwrap(), durable);
}

#[test]
fn version_two_without_journal_refuses_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    lab.promise(0, 1, 2).unwrap();
    let node = &lab.nodes[0];
    let (uid, mut doc) = node.genesis_document().unwrap();
    assert_eq!(doc.version, STORED_VERSION);
    doc.genesis = None;
    private::write(&node._store, STORE, uid, &doc, MAX_IDENTITY, true).unwrap();
    let addr = node.listen();
    let scope = node.fence.scope.clone();
    drop(lab);
    let owner = OwnerCatalog::open(&tmp.path().join("owner")).unwrap();
    assert!(owner
        .claim(&scope, &"0".repeat(64), addr, &tmp.path().join("0"))
        .is_err());
}

#[test]
fn death_after_sync_before_first_signature_keeps_only_the_promise() {
    use std::process::Command;
    const CHILD: &str = "NROC_GENESIS_TEST_DIR";
    if let Some(path) = std::env::var_os(CHILD) {
        let path = Path::new(&path);
        let lab = Lab::new(path);
        fs::write(
            path.join("ports"),
            serde_json::to_vec(&lab.nodes.each_ref().map(IdentityLease::listen)).unwrap(),
        )
        .unwrap();
        let ab = lab.pair(1);
        let ac = lab.pair(2);
        let _ = lab.nodes[0]
            .promise_at_boundary([lab.witness(0, 1, &ab), lab.witness(0, 2, &ac)], || {
                std::process::exit(37)
            });
        panic!("did not reach post-sync barrier");
    }
    let tmp = tempfile::tempdir().unwrap();
    let run = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "genesis::tests::death_after_sync_before_first_signature_keeps_only_the_promise",
        ])
        .env(CHILD, tmp.path())
        .output()
        .unwrap();
    assert_eq!(run.status.code(), Some(37), "{run:?}");
    let ports = serde_json::from_slice(&fs::read(tmp.path().join("ports")).unwrap()).unwrap();
    let owner = OwnerCatalog::open(&tmp.path().join("owner")).unwrap();
    let nodes = claim(&owner, tmp.path(), ports);
    for (i, node) in nodes.iter().enumerate() {
        assert_eq!(node.genesis_document().unwrap().1.genesis.is_some(), i == 0);
        assert!(node.genesis_certificate().unwrap().is_none());
    }
}

#[test]
fn lost_link_during_sync_requires_fresh_witnesses_for_same_promise() {
    use std::io::Read;
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    let ab = lab.pair(1);
    let ac = lab.pair(2);
    ab.0.set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .unwrap();
    let local = &lab.nodes[0];
    let result =
        local.promise_at_boundary([lab.witness(0, 1, &ab), lab.witness(0, 2, &ac)], || {
            ab.1.shutdown(std::net::Shutdown::Write)?;
            assert_eq!((&ab.0).read(&mut [0])?, 0);
            Ok(())
        });
    assert!(result.is_err());
    let persisted = local.genesis_document().unwrap().1.genesis.unwrap();
    assert!(persisted.certified.is_none());
    assert_eq!(
        lab.promise(0, 2, 1).unwrap().roster_id(),
        persisted.id(local.namespace()).unwrap()
    );
}

fn certify_lab(lab: &Lab) -> Certificate {
    let proofs = [
        lab.promise(0, 1, 2).unwrap(),
        lab.promise(1, 2, 0).unwrap(),
        lab.promise(2, 0, 1).unwrap(),
    ];
    let cert = lab.nodes[0].certify_genesis(proofs.clone()).unwrap();
    for node in &lab.nodes[1..] {
        assert_eq!(cert, node.certify_genesis(proofs.clone()).unwrap());
    }
    cert
}
#[test]
fn evidence_projects_exact_identity_order_and_rechecks_each_fence() {
    use crate::{LockedDir, State, MAX_CATALOG, OWNER};
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    let owner = &lab.owner;
    let local = &lab.nodes[0];
    assert_eq!(owner.certified_members(local).unwrap(), None);
    lab.promise(0, 1, 2).unwrap();
    assert_eq!(owner.certified_members(local).unwrap(), None);
    let cert = certify_lab(&lab);
    let evidence = owner.certified_members(local).unwrap().unwrap();
    assert_eq!(evidence.certificate(), &cert);
    let mut expected = lab.nodes.each_ref();
    expected.sort_unstable_by_key(|n| n.listen());
    for ((node, member), proof) in expected
        .into_iter()
        .zip(evidence.members())
        .zip(cert.promises())
    {
        assert_eq!(member.name(), node.fence.name);
        assert_eq!(member.listen(), node.listen());
        assert_eq!(member.server_id(), node.public_key());
        assert_eq!(member.server_id(), proof.issuer());
        assert_eq!(
            owner.certified_members(node).unwrap().as_ref(),
            Some(&evidence)
        );
    }
    let foreign = tempfile::tempdir().unwrap();
    assert!(Lab::new(foreign.path())
        .owner
        .certified_members(local)
        .is_err());
    // Well-formed catalog, same endpoints and public keys, different peer store.
    let root = LockedDir::exclusive(owner.anchor.open().unwrap()).unwrap();
    assert_eq!(
        owner.certified_members(local).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let mut state = State::load(&root, &owner.anchor).unwrap();
    state
        .fences
        .iter_mut()
        .find(|m| m.listen != local.fence.listen)
        .unwrap()
        .store_id = private::random_id().unwrap();
    private::write(&root, OWNER, owner.anchor.uid, &state, MAX_CATALOG, true).unwrap();
    drop(root);
    assert_eq!(local.genesis_certificate().unwrap(), Some(cert));
    assert!(owner
        .certified_members(local)
        .unwrap_err()
        .to_string()
        .contains("founding set does not match"));
}

#[test]
fn evidence_rejects_replaced_owner_or_identity_directory_with_live_lease() {
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    certify_lab(&lab);
    let local = &lab.nodes[0];
    for name in ["0", "owner"] {
        let original = tmp.path().join(name);
        let old = tmp.path().join("retained");
        fs::rename(&original, &old).unwrap();
        fs::DirBuilder::new().mode(0o700).create(&original).unwrap();
        assert!(lab.owner.certified_members(local).is_err());
        assert_eq!(fs::read_dir(&original).unwrap().count(), 0);
        fs::rename(&original, tmp.path().join(format!("replacement-{name}"))).unwrap();
        fs::rename(&old, &original).unwrap();
        assert!(lab.owner.certified_members(local).unwrap().is_some());
    }
}

#[test]
fn split_founding_recovers_over_one_authenticated_reconnect() {
    use crate::enrollment::{recover, serve_recovery};
    use std::{sync::atomic::AtomicBool, thread, time::Duration};
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    // B sends its promise over a direct session, then disconnects before
    // receiving the other proofs. A alone persists the complete set.
    let first = lab.promise(0, 1, 2).unwrap();
    let third = lab.promise(2, 0, 1).unwrap();
    let one = lab.pair(0);
    let two = lab.pair(2);
    let promise = lab.nodes[1]
        .promise_genesis([lab.witness(1, 0, &one), lab.witness(1, 2, &two)])
        .unwrap();
    serde_json::to_writer(&one.0, &promise).unwrap();
    one.0.shutdown(std::net::Shutdown::Write).unwrap();
    let received: Promise = serde_json::from_reader(&one.1).unwrap();
    drop((one, two));
    let proofs = [first, received, third];
    let expected = lab.nodes[0].certify_genesis(proofs).unwrap();
    let endpoints = lab.nodes.each_ref().map(IdentityLease::listen);
    let [a, b, c] = lab.listeners;
    drop(c);
    drop(lab.nodes);
    let owner = OwnerCatalog::open(&tmp.path().join("owner")).unwrap();
    let [source, target, offline] = claim(&owner, tmp.path(), endpoints);
    drop(offline);
    let stop = AtomicBool::new(false);
    let timeout = Duration::from_secs(5);
    let retry = || recover(&owner, &target, &b, endpoints[0], &stop, timeout);
    let foreign = tempfile::tempdir().unwrap();
    let other = certify_lab(&Lab::new(foreign.path()));
    assert!(owner
        .install_recovery(&target, other.promises().clone())
        .is_err());
    let mut bad = expected.promises().clone();
    bad[0].signature[0] ^= 1;
    assert!(owner.install_recovery(&target, bad).is_err());
    let path = tmp.path().join("1");
    let saved = tmp.path().join("saved");
    fs::rename(&path, &saved).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
    assert!(owner
        .install_recovery(&target, expected.promises().clone())
        .is_err());
    assert_eq!(fs::read_dir(&path).unwrap().count(), 0);
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, path).unwrap();
    assert!(target.genesis_certificate().unwrap().is_none());
    let before = fs::read(tmp.path().join("0").join(STORE)).unwrap();
    thread::scope(|s| {
        let server = s.spawn(|| serve_recovery(&owner, &source, &a, &stop, timeout));
        let receipt = retry().unwrap();
        server.join().unwrap().unwrap();
        assert_eq!(receipt.certificate(), &expected);
    });
    assert_eq!(before, fs::read(tmp.path().join("0").join(STORE)).unwrap());
    assert_eq!(target.genesis_certificate().unwrap(), Some(expected));
}

#[test]
fn recovery_challenges_reject_different_rosters_on_the_same_sockets() {
    let tmp = tempfile::tempdir().unwrap();
    let lab = Lab::new(tmp.path());
    let (tx, rx) = lab.pair(1);
    let start = |i: usize, j: usize, socket| {
        DirectSession::start(
            &lab.owner,
            &lab.nodes[i],
            &lab.listeners[i],
            socket,
            lab.nodes[j].listen(),
        )
        .unwrap()
    };
    let mut a = start(0, 1, &tx).for_recovery(&"a".repeat(64));
    let mut b = start(1, 0, &rx).for_recovery(&"b".repeat(64));
    let ap = a.respond(b.hello()).unwrap();
    let bp = b.respond(a.hello()).unwrap();
    assert!(a.verify(bp).is_err());
    assert!(b.verify(ap).is_err());
}
