//! Exercise the real binary and ensure not even an empty Rust directory gets
//! created when a Go stream already exists.
use std::{
    fs,
    process::{Command, Stdio},
    time::{Duration, Instant},
};
#[test]
fn refuse_incompatible_go_stores_without_writes() {
    for prefix in [
        "jetstream/$G/streams/ORDERS",
        "ACCOUNT/streams/ORDERS",
        "streams/ORDERS",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let store = temp.path().join(prefix);
        fs::create_dir_all(&store).unwrap();
        let bytes = b"test fixture for existing Go stream metadata";
        fs::write(store.join("meta.inf"), bytes).unwrap();
        let mut p = Command::new(env!("CARGO_BIN_EXE_nats-server"))
            .args(["-a", "127.0.0.1", "-p", "-1", "-js", "-sd"])
            .arg(temp.path())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while p.try_wait().unwrap().is_none() {
            if start.elapsed() > Duration::from_secs(3) {
                let _ = p.kill();
                let _ = p.wait();
                panic!("server started on incompatible {prefix}")
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = p.wait_with_output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr)
            .contains("refusing incompatible JetStream data"));
        assert_eq!(fs::read(store.join("meta.inf")).unwrap(), bytes);
        assert!(!temp.path().join("jetstream-rust").exists());
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
    }
}
