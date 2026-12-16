//! Black-box invocations of this package's actual binary. All signals target
//! explicitly spawned local fixture servers. Never enumerate host processes.
#![cfg(target_os = "linux")]

use serde_json::Value;
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpStream,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};
use tempfile::{tempdir, TempDir};
const SERVER: &str = env!("CARGO_BIN_EXE_nats-server");
const DURATION: Duration = Duration::from_secs(10);

fn wait(mut condition: impl FnMut() -> bool) {
    let end = Instant::now() + DURATION;
    while !condition() {
        assert!(Instant::now() < end, "timed out waiting for local process");
        thread::sleep(Duration::from_millis(12));
    }
}
fn cli(args: &[&str]) -> Output {
    Command::new(SERVER).args(args).output().unwrap()
}
fn contents(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}
struct Instance {
    dir: TempDir,
    child: Child,
    config: PathBuf,
    pid: PathBuf,
    ports: PathBuf,
    log: PathBuf,
    addr: String,
}
impl Drop for Instance {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}
impl Instance {
    fn new(config_text: &str, flags: &[&str]) -> Self {
        let dir = tempdir().unwrap();
        let config = dir.path().join("server.conf");
        let pid = dir.path().join("server.pid");
        let log = dir.path().join("service.log");
        fs::write(&config, config_text).unwrap();
        let child = Command::new(SERVER)
            .args(["-a", "127.0.0.1", "-p", "-1", "--ports_file_dir"])
            .arg(dir.path())
            .arg("-P")
            .arg(&pid)
            .arg("--log")
            .arg(&log)
            .arg("-c")
            .arg(&config)
            .args(flags)
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        let ports = dir.path().join(format!("nats-server_{}.ports", child.id()));
        let mut s = Self {
            dir,
            child,
            config,
            pid,
            ports,
            log,
            addr: String::new(),
        };
        wait(|| {
            assert!(
                s.child.try_wait().unwrap().is_none(),
                "unexpected exit: {}",
                contents(&s.log)
            );
            s.ports.exists() && contents(&s.log).contains("Server is ready")
        });
        assert_eq!(contents(&s.pid).trim(), s.child.id().to_string());
        let urls: Value = serde_json::from_str(&contents(&s.ports)).unwrap();
        s.addr = urls["nats"][0]
            .as_str()
            .unwrap()
            .strip_prefix("nats://")
            .unwrap()
            .to_string();
        s
    }
    fn connect(&self) -> (BufReader<TcpStream>, Value) {
        let sock = TcpStream::connect(&self.addr).unwrap();
        sock.set_read_timeout(Some(DURATION)).unwrap();
        let mut reader = BufReader::new(sock);
        let info = line(&mut reader);
        let info = serde_json::from_str(info.strip_prefix("INFO ").unwrap()).unwrap();
        (reader, info)
    }
    fn signal(&mut self, action: &str, by_file: bool) {
        assert!(self.child.try_wait().unwrap().is_none());
        let id = if by_file {
            self.pid.to_string_lossy().to_string()
        } else {
            self.child.id().to_string()
        };
        let out = cli(&[
            if by_file { "--signal" } else { "-sl" },
            &format!("{action}={id}"),
        ]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    fn finished(&mut self) {
        wait(|| self.child.try_wait().unwrap().is_some());
        assert!(self.child.wait().unwrap().success());
        assert!(!self.ports.exists());
    }
}
fn line(sock: &mut BufReader<TcpStream>) -> String {
    let mut l = String::new();
    assert!(sock.read_line(&mut l).unwrap() > 0, "unexpected EOF");
    l.trim_end().to_string()
}

#[test]
fn validate_no_launch_compare_reload_and_reject_unscoped_commands() {
    let dir = tempdir().unwrap();
    let a = dir.path().join("a.conf");
    let b = dir.path().join("b.conf");
    let logfile = dir.path().join("not-created");
    fs::write(
        &a,
        format!(
            "port: 5001\nmax_payload: 1024\nlog_file: \"{}\"\n",
            logfile.display()
        ),
    )
    .unwrap();
    fs::write(&b, "port: 5001\nmax_payload: 2048\n").unwrap();
    let check = || {
        cli(&[
            "-c",
            a.to_str().unwrap(),
            "-t",
            "--test_reload",
            b.to_str().unwrap(),
        ])
    };
    let ok = check();
    assert!(ok.status.success());
    assert!(String::from_utf8_lossy(&ok.stderr).contains("can be reloaded"));
    fs::write(&b, "port: 5002\n").unwrap();
    assert_eq!(check().status.code(), Some(3));
    assert!(!logfile.exists());
    for expr in [
        "reload",
        "term=",
        "reload=0",
        "ldm=1",
        "quit=*",
        "reopen=*.pid",
    ] {
        assert!(!cli(&["--signal", expr]).status.success(), "{expr}");
    }
    for args in [
        &["-ms", "-1"][..],
        &["-m", "-1", "--https_port", "-1"],
        &["--profile", "-1", "-a", "192.0.2.1"],
    ] {
        let mut cmd = vec!["-t", "-c", a.to_str().unwrap()];
        cmd.extend_from_slice(args);
        assert!(!cli(&cmd).status.success(), "{cmd:?}");
    }
}
#[test]
fn reload_and_reopen_preserve_the_live_session() {
    let mut s = Instance::new("max_payload: 1024\n", &[]);
    let (mut c, info) = s.connect();
    assert_eq!(info["max_payload"], 1024);
    c.get_mut()
        .write_all(b"CONNECT {\"verbose\":false}\r\nPING\r\n")
        .unwrap();
    assert_eq!(line(&mut c), "PONG");
    fs::write(&s.config, "max_payload: 2048\n").unwrap();
    s.signal("reload", false);
    wait(|| contents(&s.log).contains("Reloaded server configuration"));
    assert_eq!(s.connect().1["max_payload"], 2048);
    fs::write(&s.config, "unknown_property: invalid\n").unwrap();
    s.signal("reload", true);
    wait(|| contents(&s.log).contains("Reload failed"));
    assert_eq!(s.connect().1["max_payload"], 2048);
    let archive = s.dir.path().join("prior.log");
    fs::rename(&s.log, &archive).unwrap();
    s.signal("reopen", true);
    wait(|| contents(&s.log).contains("File log re-opened"));
    assert!(contents(&archive).contains("Server is ready"));
    c.get_mut().write_all(b"PING\r\n").unwrap();
    assert_eq!(line(&mut c), "PONG");
    s.signal("term", false);
    s.finished();
}
#[test]
fn lame_duck_notifies_existing_clients_and_closes_the_listener() {
    let mut s = Instance::new(
        "lame_duck_duration: \"30s\"\nlame_duck_grace_period: \"350ms\"\n",
        &[],
    );
    let (mut c, _) = s.connect();
    c.get_mut()
        .write_all(b"CONNECT {\"verbose\":false,\"protocol\":1}\r\nPING\r\n")
        .unwrap();
    assert_eq!(line(&mut c), "PONG");
    assert!(line(&mut c).starts_with("INFO "));
    s.signal("ldm", false);
    let event = line(&mut c);
    let v: Value = serde_json::from_str(event.strip_prefix("INFO ").unwrap()).unwrap();
    assert_eq!(v["ldm"], true);
    assert!(TcpStream::connect(&s.addr).is_err());
    s.finished();
}
#[test]
fn trace_does_not_print_connection_credentials_or_private_headers() {
    let mut s = Instance::new("authorization {token: \"synthetic-token\"}\n", &["-DVV"]);
    let (mut c, _) = s.connect();
    c.get_mut()
        .write_all(
            b"CONNECT {\"auth_token\":\"synthetic-token\",\"headers\":true,\"verbose\":false}\r\n",
        )
        .unwrap();
    let h = "NATS/1.0\r\nX-Marker: public-hint\r\nAuthorization: private-example\r\n\r\n";
    let req = format!(
        "SUB t 3\r\nHPUB t {} {}\r\n{h}foo\r\nPING\r\n",
        h.len(),
        h.len() + 3
    );
    c.get_mut().write_all(req.as_bytes()).unwrap();
    assert!(line(&mut c).starts_with("HMSG t 3 "));
    let mut body = String::new();
    while !body.ends_with("PONG\r\n") {
        assert!(c.read_line(&mut body).unwrap() > 0);
    }
    assert!(body.contains("Authorization: private-example"));
    s.signal("quit", false);
    s.finished();
    let log = contents(&s.log);
    assert!(log.contains("X-Marker: public-hint"));
    assert!(log.contains("Authorization: [redacted]"));
    assert!(log.contains("$SYS.ACCOUNT.$G.CONNECT"));
    assert!(!log.contains("private-example") && !log.contains("synthetic-token"));
}
