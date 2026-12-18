// SPDX-License-Identifier: Apache-2.0
#![cfg(target_os = "linux")]

use fs2::FileExt;
use nats_local_owner_catalog::{IdentityLease, OwnerCatalog, Scope};
use std::{
    fs::{self, DirBuilder, File, Permissions},
    io::{self, BufRead, BufReader, Read, Write},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::fs::{symlink, DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;

const OWNER: &str = "owner-v1.catalog";
const STORE: &str = "identity-v1.local";
const TIMEOUT: Duration = Duration::from_secs(6);

fn local(p: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, p)
}
fn scope(first: u16) -> Scope {
    Scope::new("triple", [first + 2, first, first + 1].map(local)).unwrap()
}
fn mkdir(root: &Path, name: &str) -> PathBuf {
    let out = root.join(name);
    DirBuilder::new().mode(0o700).create(&out).unwrap();
    out
}
fn fixture() -> (TempDir, PathBuf, PathBuf) {
    let work = tempfile::tempdir().unwrap();
    let home = mkdir(work.path(), "catalog");
    let a = mkdir(work.path(), "member-a");
    (work, home, a)
}
fn reason<T>(r: io::Result<T>, expected: &str) {
    let err = r
        .err()
        .unwrap_or_else(|| panic!("unexpected success; expected {expected}"));
    assert!(
        err.to_string().contains(expected),
        "{err:?} does not contain {expected}"
    );
}
fn identity(a: &IdentityLease) -> [String; 3] {
    [a.namespace(), a.public_key(), a.store_id()].map(str::to_owned)
}

/// Hidden synthetic helper only called by these integration tests. It
/// never creates listeners and never opens paths other than test inputs.
#[test]
#[ignore = "real subprocess helper, invoked by the process-exclusion tests"]
fn child_fixture() {
    let Some(mode) = std::env::var_os("NROC_PROCESS_TEST_MODE") else {
        return;
    };
    let root = PathBuf::from(std::env::var_os("NROC_PROCESS_TEST_ROOT").unwrap());
    let store = PathBuf::from(std::env::var_os("NROC_PROCESS_TEST_STORE").unwrap());
    let base: u16 = std::env::var("NROC_PROCESS_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let endpoint = local(base);
    let emit = |value: String| {
        println!("\nNROC {value}");
        io::stdout().flush().unwrap();
    };
    if mode == "hold-catalog" {
        let fd = File::open(root).unwrap();
        FileExt::try_lock_exclusive(&fd).unwrap();
        emit("catalog-locked".into());
        io::stdin().read_exact(&mut [0]).unwrap();
        return;
    }
    if mode == "race" {
        emit("armed".into());
        io::stdin().read_exact(&mut [0]).unwrap();
    }
    let result =
        OwnerCatalog::open(&root).and_then(|c| c.claim(&scope(base), "A", endpoint, &store));
    if mode == "race" {
        match result {
            Ok(lease) => {
                emit("won ".to_owned() + &identity(&lease).join(" "));
                io::stdin().read_exact(&mut [0]).unwrap();
            }
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.to_string().contains("endpoint already fenced") =>
            {
                emit("lost".into());
            }
            Err(e) => panic!("unexpected race outcome: {e}"),
        }
    } else if mode == "expect-busy" {
        assert_eq!(result.err().unwrap().kind(), io::ErrorKind::WouldBlock);
        emit("busy".into());
    } else {
        let lease = result.unwrap();
        emit(identity(&lease).join(" "));
        if mode == "hold" {
            io::stdin().read_exact(&mut [0]).unwrap();
        } else {
            assert_eq!(mode, "release");
        }
    }
}

struct Process(Child, mpsc::Receiver<Result<String, String>>);

impl Process {
    fn begin(mode: &str, at: u16, root: &Path, store: &Path) -> (Self, String) {
        let inner = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child_fixture", "--ignored", "--nocapture"])
            .env("NROC_PROCESS_TEST_MODE", mode)
            .env("NROC_PROCESS_TEST_ROOT", root)
            .env("NROC_PROCESS_TEST_STORE", store)
            .env("NROC_PROCESS_TEST_PORT", at.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let (tx, rx) = mpsc::channel();
        let mut process = Self(inner, rx);
        let pipe = process.0.stdout.take().unwrap();
        // Read asynchronously so a stuck/early-failing worker never hangs CI.
        thread::spawn(move || {
            let mut seen = String::new();
            for line in BufReader::new(pipe).lines() {
                let Ok(line) = line else { break };
                if let Some(mark) = line.strip_prefix("NROC ") {
                    let _ = tx.send(Ok(mark.to_owned()));
                    // Drain stdout through process exit. Closing here breaks
                    // libtest's subsequent status writes on the same pipe.
                    continue;
                }
                if seen.len() < 2000 {
                    seen.push_str(&line);
                    seen.push('\n');
                }
            }
            let _ = tx.send(Err(seen));
        });
        let mark = process.receipt();
        (process, mark)
    }

    fn receipt(&self) -> String {
        self.1
            .recv_timeout(TIMEOUT)
            .expect("child receipt deadline")
            .expect("child stopped without receipt")
    }

    fn signal(&mut self) {
        self.0.stdin.as_mut().unwrap().write_all(b"x").unwrap();
    }

    fn wait(mut self) -> ExitStatus {
        let deadline = Instant::now() + TIMEOUT;
        while Instant::now() < deadline {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            thread::sleep(Duration::from_millis(8));
        }
        panic!("child process exit deadline");
    }

    fn complete(mut self) {
        self.signal();
        assert!(self.wait().success());
    }

    fn kill(mut self) {
        self.0.kill().unwrap();
        assert!(!self.wait().success());
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // This is the exact test subprocess, never an external process.
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[test]
fn process_store_lock_and_cold_identity_after_sigkill() {
    let (_work, root, member) = fixture();
    let c = OwnerCatalog::provision(&root).unwrap();
    let (holder, first) = Process::begin("hold", 31401, &root, &member);
    let split = first.split_whitespace().collect::<Vec<_>>();
    assert_eq!(split.len(), 3);
    assert_eq!(split[0], c.namespace());
    let (second, denied) = Process::begin("expect-busy", 31401, &root, &member);
    assert_eq!(denied, "busy");
    assert!(second.wait().success());
    let before = fs::read(root.join(OWNER)).unwrap();
    holder.kill();
    let (third, cold) = Process::begin("release", 31401, &root, &member);
    assert!(third.wait().success());
    assert_eq!(cold, first);
    assert_eq!(fs::read(root.join(OWNER)).unwrap(), before);
}

#[test]
fn actual_owner_catalog_lock_prevents_new_fence() {
    let (_work, root, store) = fixture();
    let catalog = OwnerCatalog::provision(&root).unwrap();
    let before = fs::read(root.join(OWNER)).unwrap();
    let (holder, mark) = Process::begin("hold-catalog", 31401, &root, &store);
    assert_eq!(mark, "catalog-locked");
    assert_eq!(
        catalog
            .claim(&scope(31401), "A", local(31401), &store)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(fs::read(root.join(OWNER)).unwrap(), before);
    assert_eq!(fs::read_dir(&store).unwrap().count(), 0);
    holder.complete();
    let (next, _) = Process::begin("release", 31401, &root, &store);
    assert!(next.wait().success());
}

#[test]
fn two_real_first_claimants_can_never_own_one_endpoint() {
    for _ in 0..4 {
        let (work, root, left) = fixture();
        let right = mkdir(work.path(), "member-other");
        let c = OwnerCatalog::provision(&root).unwrap();
        let (mut one, armed_a) = Process::begin("race", 31401, &root, &left);
        let (mut two, armed_b) = Process::begin("race", 31401, &root, &right);
        assert_eq!([armed_a.as_str(), armed_b.as_str()], ["armed", "armed"]);
        one.signal();
        two.signal();
        let a = one.receipt();
        let b = two.receipt();
        let (won, claim, rejected) = match (a.strip_prefix("won "), b.strip_prefix("won ")) {
            (Some(id), None) if b == "lost" => {
                one.complete();
                assert!(two.wait().success());
                (&left, id, &right)
            }
            (None, Some(id)) if a == "lost" => {
                two.complete();
                assert!(one.wait().success());
                (&right, id, &left)
            }
            _ => panic!("not exactly one claimant"),
        };
        let exact = c.claim(&scope(31401), "A", local(31401), won).unwrap();
        assert_eq!(identity(&exact).join(" "), claim);
        reason(
            c.claim(&scope(31401), "A", local(31401), rejected),
            "already fenced",
        );
        assert_eq!(fs::read_dir(rejected).unwrap().count(), 0);
    }
}

#[test]
fn disjoint_scopes_may_use_same_display_labels_and_overlap_is_denied() {
    let (work, root, a) = fixture();
    let b = mkdir(work.path(), "member-b");
    let c = OwnerCatalog::provision(&root).unwrap();
    let (one, west) = Process::begin("hold", 31401, &root, &a);
    let (two, east) = Process::begin("hold", 32401, &root, &b);
    assert_ne!(west, east);
    assert_eq!(
        west.split_whitespace().next(),
        east.split_whitespace().next()
    );
    let unclaimed = mkdir(work.path(), "unclaimed");
    let overlap = Scope::new("other-name", [31402, 33402, 33403].map(local)).unwrap();
    reason(
        c.claim(&overlap, "X", local(33403), &unclaimed),
        "conflicts with a durable fence",
    );
    reason(
        c.claim(&scope(31401), "A", local(31402), &unclaimed),
        "conflicts with a durable fence",
    );
    assert_eq!(fs::read_dir(&unclaimed).unwrap().count(), 0);
    one.complete();
    two.complete();
    let killed = OwnerCatalog::open(&root).unwrap();
    let before = fs::read(root.join(OWNER)).unwrap();
    reason(
        killed.claim(&scope(31401), "A", local(31401), &unclaimed),
        "already fenced",
    );
    assert_eq!(fs::read(root.join(OWNER)).unwrap(), before);
}

#[test]
fn replaced_and_copied_directories_cannot_reuse_identity() {
    let (work, root, store) = fixture();
    let c = OwnerCatalog::provision(&root).unwrap();
    let lease = c.claim(&scope(31401), "A", local(31401), &store).unwrap();
    let first = identity(&lease);
    drop(lease);
    let saved = work.path().join("old-store");
    fs::rename(&store, &saved).unwrap();
    mkdir(work.path(), "member-a");
    reason(
        c.claim(&scope(31401), "A", local(31401), &store),
        "already fenced",
    );
    fs::copy(saved.join(STORE), store.join(STORE)).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &store),
        "already fenced",
    );
    let recovered = c.claim(&scope(31401), "A", local(31401), &saved).unwrap();
    assert_eq!(
        identity(&recovered),
        first,
        "same directory inode retains identity"
    );
    drop(recovered);

    let old = work.path().join("old-catalog");
    fs::rename(&root, &old).unwrap();
    mkdir(work.path(), "catalog");
    fs::copy(old.join(OWNER), root.join(OWNER)).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &saved),
        "directory was replaced",
    );
    reason(
        OwnerCatalog::open(&root),
        "invalid or foreign owner catalog",
    );
}

#[test]
fn symlink_hardlink_and_wrong_permissions_are_rejected() {
    let (work, root, store) = fixture();
    let link = work.path().join("catalog-link");
    symlink(&root, &link).unwrap();
    assert!(OwnerCatalog::provision(&link).is_err());
    let anc = work.path().join("ancestor-link");
    symlink(work.path(), &anc).unwrap();
    assert!(OwnerCatalog::provision(&anc.join("catalog")).is_err());
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    fs::set_permissions(&root, Permissions::from_mode(0o750)).unwrap();
    reason(OwnerCatalog::provision(&root), "mode 0700");
    fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    let c = OwnerCatalog::provision(&root).unwrap();
    let fake_store = work.path().join("wrong-store");
    symlink(&store, &fake_store).unwrap();
    assert!(c
        .claim(&scope(31401), "A", local(31401), &fake_store)
        .is_err());
    let lease = c.claim(&scope(31401), "A", local(31401), &store).unwrap();
    drop(lease);
    let marker = store.join(STORE);
    let outside = work.path().join("other-link");
    fs::hard_link(&marker, &outside).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &store),
        "one-link",
    );
    fs::remove_file(&outside).unwrap(); // only the synthetic extra hardlink
    fs::set_permissions(&marker, Permissions::from_mode(0o644)).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &store),
        "mode 0600",
    );
    fs::set_permissions(&marker, Permissions::from_mode(0o600)).unwrap();
    let moved = work.path().join("identity-original");
    fs::rename(&marker, &moved).unwrap();
    symlink(&moved, &marker).unwrap();
    assert!(c.claim(&scope(31401), "A", local(31401), &store).is_err());
    assert!(moved.is_file());
}

#[test]
fn changed_seed_and_other_store_state_do_not_provision() {
    let (work, root, store) = fixture();
    let c = OwnerCatalog::provision(&root).unwrap();
    let not_empty = mkdir(work.path(), "foreign");
    fs::write(not_empty.join("raft.full"), b"untouched synthetic marker").unwrap();
    let old = fs::read(root.join(OWNER)).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &not_empty),
        "unexpected data",
    );
    assert_eq!(fs::read(root.join(OWNER)).unwrap(), old);
    assert_eq!(
        fs::read(not_empty.join("raft.full")).unwrap(),
        b"untouched synthetic marker"
    );
    let b = mkdir(work.path(), "member-b");
    drop(c.claim(&scope(31401), "A", local(31401), &store).unwrap());
    drop(c.claim(&scope(31401), "B", local(31402), &b).unwrap());
    let wrong = fs::read(b.join(STORE)).unwrap();
    fs::write(store.join(STORE), wrong).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &store),
        "does not match",
    );
    fs::write(root.join(OWNER), b"malformed, not a fresh installation").unwrap();
    assert!(OwnerCatalog::open(&root).is_err());
    assert!(OwnerCatalog::provision(&root).is_err());
}

#[test]
fn read_only_open_and_scope_validation_leave_no_new_state() {
    let (work, root, store) = fixture();
    assert!(OwnerCatalog::open(&root).is_err());
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    let c = OwnerCatalog::provision(&root).unwrap();
    let initial = fs::read(root.join(OWNER)).unwrap();
    let again = OwnerCatalog::open(&root).unwrap();
    assert_eq!(again.namespace(), c.namespace());
    assert!(Scope::new("triple", [40, 31402, 31403].map(local)).is_err());
    assert!(Scope::new("triple", [31402, 31402, 31403].map(local)).is_err());
    assert!(Scope::new(
        "triple",
        [
            local(31401),
            local(31402),
            SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 2), 31403),
        ]
    )
    .is_err());
    reason(
        c.claim(&scope(31401), "A", local(40001), &store),
        "not an endpoint",
    );
    let nested = mkdir(&root, "nested");
    reason(
        c.claim(&scope(31401), "A", local(31401), &nested),
        "unexpected data",
    );
    fs::remove_dir(&nested).unwrap(); // empty synthetic child
    let unsafe_parent = mkdir(work.path(), "unsafe-parent");
    let leaf = mkdir(&unsafe_parent, "inner");
    fs::set_permissions(&unsafe_parent, Permissions::from_mode(0o777)).unwrap();
    reason(
        c.claim(&scope(31401), "A", local(31401), &leaf),
        "untrusted directory ancestor",
    );
    assert_eq!(fs::read(root.join(OWNER)).unwrap(), initial);
    assert_eq!(fs::read_dir(&store).unwrap().count(), 0);
}
