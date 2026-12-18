// SPDX-License-Identifier: Apache-2.0
//! Interrupt founding at deterministic, durable boundaries, then resume with
//! unmodified broker processes. No private files are edited by the test.
#![cfg(all(target_os = "linux", feature = "local-enrollment"))]
use nats_local_owner_catalog::{attestation::DirectSession, broker::Plan, OwnerCatalog, Scope};
use rustix::process::{kill_process, Pid, Signal};
use std::{
    fs,
    io::{BufRead, BufReader},
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    os::unix::fs::DirBuilderExt,
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

struct Process(Child);

impl Process {
    fn terminate(mut self) {
        let pid = Pid::from_raw(self.0.id().try_into().unwrap()).unwrap();
        kill_process(pid, Signal::TERM).unwrap();
        until("SIGTERM during certificate recovery", || {
            self.0.try_wait().unwrap().is_some_and(|exit| {
                assert!(exit.success(), "unexpected termination {exit}");
                true
            })
        });
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn until(label: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(12);
    while !condition() {
        assert!(Instant::now() < deadline, "{label} timed out");
        thread::sleep(Duration::from_millis(30));
    }
}

fn directory(path: &Path) {
    fs::DirBuilder::new().mode(0o700).create(path).unwrap();
}

fn resume(certified: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let owner = tmp.path().join("owner");
    directory(&owner);
    OwnerCatalog::provision(&owner).unwrap();
    let names = ["A", "B", "C"];
    let paths = names.map(|n| tmp.path().join(n));
    let sockets = [(); 6].map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let ports = sockets
        .each_ref()
        .map(|s| SocketAddrV4::new(Ipv4Addr::LOCALHOST, s.local_addr().unwrap().port()));
    let routes = [ports[0], ports[1], ports[2]];
    let scope = Scope::new("triple", routes).unwrap();
    let claim = |i: usize| {
        Plan::inspect(
            &owner,
            scope.clone(),
            names[i],
            routes[i],
            &paths[i].join("store"),
        )
        .unwrap()
        .claim()
        .unwrap()
    };
    let leases = [0, 1, 2].map(|i| {
        directory(&paths[i]);
        let seeds = routes
            .iter()
            .filter(|a| **a != routes[i])
            .map(|a| format!("\"nats-route://{a}\""))
            .collect::<Vec<_>>()
            .join(",");
        fs::write(paths[i].join("broker.conf"), format!(
            "server_name: {}\njetstream {{ store_dir: store }}\ncluster {{ name: triple\n listen: \"{}\"\n routes: [{seeds}]\n pool_size: -1\n compression: off }}\n",
            names[i], routes[i])).unwrap();
        claim(i)
    });
    let promises = [0, 1, 2].map(|i| {
        let local = &leases[i];
        let pairs = [(i + 1) % 3, (i + 2) % 3].map(|j| {
            let out = TcpStream::connect(routes[j]).unwrap();
            (j, out, sockets[j].accept().unwrap().0)
        });
        let proof = pairs.each_ref().map(|(j, out, incoming)| {
            let peer = &leases[*j];
            let mut a = DirectSession::start(
                local.owner(),
                local.identity(),
                &sockets[i],
                out,
                routes[*j],
            )
            .unwrap();
            let mut b = DirectSession::start(
                peer.owner(),
                peer.identity(),
                &sockets[*j],
                incoming,
                routes[i],
            )
            .unwrap();
            let ap = a.respond(b.hello()).unwrap();
            let bp = b.respond(a.hello()).unwrap();
            b.verify(ap).unwrap();
            a.verify(bp).unwrap()
        });
        local.identity().promise_genesis(proof).unwrap()
    });
    let keys = leases
        .each_ref()
        .map(|l| l.identity().public_key().to_owned());
    let certificate = certified.then(|| leases[0].identity().certify_genesis(promises).unwrap());
    drop(leases);
    drop(sockets);
    let start = |i: usize| {
        Process(
            Command::new(env!("CARGO_BIN_EXE_nats-server"))
                .args([
                    "-a",
                    "127.0.0.1",
                    "-p",
                    &ports[i + 3].port().to_string(),
                    "-c",
                    "broker.conf",
                ])
                .env("NATS_R3_LOCAL_OWNER", &owner)
                .current_dir(&paths[i])
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    };
    let info = |i: usize| {
        let socket =
            TcpStream::connect_timeout(&ports[i + 3].into(), Duration::from_millis(200)).ok()?;
        socket
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut line = String::new();
        BufReader::new(socket).read_line(&mut line).unwrap();
        let json: serde_json::Value =
            serde_json::from_str(line.strip_prefix("INFO ").unwrap()).unwrap();
        assert_eq!(json["server_id"], keys[i]);
        Some(json["jetstream"] == true)
    };
    if let Some(expected) = certificate {
        // B can acquire the *same* certificate from A with C still absent.
        // Neither a live pair nor the certificate alone opens any Raft disk.
        let b = paths[1].join("store.r3.identity/identity-v1.local");
        let before = fs::metadata(&b).unwrap().len();
        let processes = [start(0), start(1)];
        until("two Core listeners", || {
            [0, 1].iter().all(|&i| info(i) == Some(false))
        });
        until("certificate recovery", || {
            fs::metadata(&b).unwrap().len() > before
        });
        assert!(paths.iter().all(|p| !p.join("store/raft.full").exists()));
        for process in processes {
            process.terminate();
        }
        let lease = claim(1);
        let evidence = lease
            .owner()
            .certified_members(lease.identity())
            .unwrap()
            .unwrap();
        assert_eq!(*evidence.certificate(), expected);
    }
    let _processes = [start(0), start(1), start(2)];
    until("three voters", || {
        [0, 1, 2].iter().all(|&i| info(i) == Some(true))
    });
    assert!(paths.iter().all(|p| p.join("store/raft.full").is_file()));
}

#[test]
fn promises_only_can_finish_founding() {
    resume(false)
}

#[test]
fn original_certificate_recovers_before_third_returns() {
    resume(true)
}
