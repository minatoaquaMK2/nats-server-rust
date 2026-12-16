//! Per-server logging, shared by the listener and its protocol sessions.
//! CONNECT fields and INFO nonces are never formatted, even with verbose tracing.
use crate::{
    fields::{boolean, number, text, Res},
    proto::Command,
};
use chrono::{Local, Utc};
use nats_conf::Value as V;
use std::{
    collections::VecDeque,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    net::{TcpStream, ToSocketAddrs, UdpSocket},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU8, Ordering},
        Mutex,
    },
    time::Duration,
};

const DEBUG: u8 = 1;
const TRACE: u8 = 2;
const VERBOSE: u8 = 4;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogOptions {
    pub cli: bool,
    pub file: Option<PathBuf>,
    pub syslog: bool,
    pub remote: Option<String>,
    pub timestamps: bool,
    pub utc: bool,
    pub debug: bool,
    pub trace: bool,
    pub verbose: bool,
    pub headers: bool,
    pub max_size: usize,
    pub max_files: usize,
    pub max_message: usize,
}
impl Default for LogOptions {
    fn default() -> Self {
        Self {
            cli: false,
            file: None,
            syslog: false,
            remote: None,
            timestamps: true,
            utc: false,
            debug: false,
            trace: false,
            verbose: false,
            headers: false,
            max_size: 0,
            max_files: 0,
            max_message: 0,
        }
    }
}
pub const KEYS: &[&str] = &[
    "logfile",
    "log_file",
    "logfile_size_limit",
    "log_size_limit",
    "logfile_max_num",
    "log_max_num",
    "syslog",
    "remote_syslog",
    "debug",
    "trace",
    "trace_verbose",
    "trace_headers",
    "logtime",
    "logtime_utc",
    "max_traced_msg_len",
];
pub fn flag(raw: &str) -> Res<bool> {
    match raw {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        _ => Err("invalid boolean flag".to_string()),
    }
}
impl LogOptions {
    pub fn set(&mut self, k: &str, v: &V) -> Res<()> {
        match k {
            "logfile" | "log_file" => {
                self.file = Some(text(v)?).filter(|s| !s.is_empty()).map(Into::into)
            }
            "logfile_size_limit" | "log_size_limit" => self.max_size = number(v)?,
            "logfile_max_num" | "log_max_num" => self.max_files = number(v)?,
            "syslog" => self.syslog = boolean(v)?,
            "remote_syslog" => self.remote = Some(text(v)?).filter(|s| !s.is_empty()),
            "debug" => self.debug = boolean(v)?,
            "trace" => self.trace = boolean(v)?,
            "trace_verbose" => {
                self.verbose = boolean(v)?;
                self.trace = self.verbose;
            }
            "trace_headers" => {
                self.headers = boolean(v)?;
                self.trace = self.headers;
            }
            "logtime" => self.timestamps = boolean(v)?,
            "logtime_utc" => self.utc = boolean(v)?,
            "max_traced_msg_len" => self.max_message = number(v)?,
            _ => return Err(format!("unknown logging option {k}")),
        }
        Ok(())
    }
    pub fn apply(&mut self, k: &str, v: &str) -> Res<bool> {
        let key = match k {
            "D" => "debug",
            "V" => "trace",
            "VV" => "trace_verbose",
            "DV" | "DVV" => {
                let on = flag(v)?;
                self.debug = on;
                self.trace = on;
                self.verbose = on && k == "DVV";
                return Ok(true);
            }
            "T" => "logtime",
            "s" => "syslog",
            "r" => "remote_syslog",
            "log" | "l" => "log_file",
            other if KEYS.contains(&other) => other,
            _ => return Ok(false),
        };
        let val = match key {
            "remote_syslog" | "log_file" => V::String(v.into()),
            "log_size_limit" | "max_traced_msg_len" => {
                V::Integer(v.parse().map_err(|_| format!("invalid integer for {k}"))?)
            }
            _ => V::Bool(flag(v)?),
        };
        self.set(key, &val)?;
        Ok(true)
    }
    pub fn validate(&self) -> Res<()> {
        if let Some(url) = self.remote.as_deref() {
            endpoint(url).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    fn mask(&self) -> u8 {
        u8::from(self.debug) * DEBUG
            | u8::from(self.trace) * TRACE
            | u8::from(self.verbose) * VERBOSE
    }
}
fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}
fn endpoint(url: &str) -> io::Result<(&str, &str)> {
    let (kind, addr) = url.split_once("://").unwrap_or(("udp", url));
    if !matches!(kind, "udp" | "tcp")
        || addr.contains(['/', '@', '?', '#'])
        || addr.contains(char::is_whitespace)
    {
        return Err(invalid(
            "remote_syslog expects udp://host:port or tcp://host:port",
        ));
    }
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| invalid("missing remote_syslog port"))?;
    if host.is_empty() || port.parse::<u16>().unwrap_or(0) == 0 {
        return Err(invalid("invalid remote_syslog endpoint"));
    }
    Ok((kind, addr))
}
struct FileLog {
    file: File,
    path: PathBuf,
    size: u64,
    rotated: VecDeque<PathBuf>,
}
fn open_file(path: &Path) -> io::Result<File> {
    let mut o = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o600);
    }
    o.create(true).append(true).open(path)
}
impl FileLog {
    fn open(path: &Path) -> io::Result<Self> {
        let file = open_file(path)?;
        let size = file.metadata()?.len();
        Ok(Self {
            file,
            path: path.to_owned(),
            size,
            rotated: VecDeque::new(),
        })
    }
    fn write(&mut self, line: &[u8], opts: &LogOptions) -> io::Result<()> {
        self.file.write_all(line)?;
        self.size = self.size.saturating_add(line.len() as u64);
        if opts.max_size > 0 && self.size >= opts.max_size as u64 {
            self.file.flush()?;
            let mut backup = self.path.as_os_str().to_owned();
            backup.push(format!(".{}", Utc::now().format("%Y.%m.%d-%H.%M.%S.%9f")));
            let backup = PathBuf::from(backup);
            if backup.try_exists()? {
                return Err(invalid("rotated log already exists"));
            }
            fs::rename(&self.path, &backup)?;
            match open_file(&self.path) {
                Ok(file) => {
                    self.file = file;
                    self.size = 0;
                }
                Err(e) => {
                    if !self.path.exists() {
                        let _ = fs::rename(&backup, &self.path);
                    }
                    return Err(e);
                }
            }
            if opts.max_files > 0 {
                // Only expire rotations this instance created; never sweep arbitrary
                // lookalike paths from a directory owned by the operator.
                self.rotated.push_back(backup);
                while self.rotated.len() >= opts.max_files {
                    if let Some(expired) = self.rotated.pop_front() {
                        let _ = fs::remove_file(expired);
                    }
                }
            }
        }
        Ok(())
    }
}
enum Sink {
    Silent,
    Stderr,
    File(FileLog),
    Udp(UdpSocket),
    Tcp(TcpStream),
    #[cfg(unix)]
    Local(std::os::unix::net::UnixDatagram),
}
impl Sink {
    fn open(o: &LogOptions) -> io::Result<Self> {
        if let Some(path) = &o.file {
            return Ok(Self::File(FileLog::open(path)?));
        }
        if let Some(url) = &o.remote {
            let (kind, dest) = endpoint(url)?;
            let addr = dest
                .to_socket_addrs()?
                .next()
                .ok_or_else(|| invalid("empty remote_syslog address"))?;
            if kind == "tcp" {
                let stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
                stream.set_write_timeout(Some(Duration::from_millis(250)))?;
                return Ok(Self::Tcp(stream));
            }
            let socket = UdpSocket::bind(if addr.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            })?;
            socket.connect(addr)?;
            socket.set_nonblocking(true)?;
            return Ok(Self::Udp(socket));
        }
        if o.syslog {
            #[cfg(unix)]
            {
                let socket = std::os::unix::net::UnixDatagram::unbound()?;
                socket
                    .connect("/dev/log")
                    .or_else(|_| socket.connect("/var/run/syslog"))?;
                socket.set_nonblocking(true)?;
                return Ok(Self::Local(socket));
            }
            #[cfg(not(unix))]
            return Err(invalid("local syslog needs Unix"));
        }
        Ok(if o.cli || o.debug || o.trace {
            Self::Stderr
        } else {
            Self::Silent
        })
    }
    fn emit(
        &mut self,
        opts: &LogOptions,
        level: &str,
        message: fmt::Arguments<'_>,
    ) -> io::Result<()> {
        if matches!(self, Self::Silent) {
            return Ok(());
        }
        let now = Utc::now();
        let stamp = if !opts.timestamps {
            String::new()
        } else if opts.utc {
            now.format("%Y/%m/%d %H:%M:%S%.6f ").to_string()
        } else {
            now.with_timezone(&Local)
                .format("%Y/%m/%d %H:%M:%S%.6f ")
                .to_string()
        };
        let pid = std::process::id();
        let clean = message
            .to_string()
            .replace('\r', "\\r")
            .replace('\n', "\\n");
        let line = format!("[{pid}] {stamp}[{level}] {clean}\n");
        match self {
            Self::File(file) => file.write(line.as_bytes(), opts),
            Self::Stderr => io::stderr().lock().write_all(line.as_bytes()),
            _ => {
                let pri = match level {
                    "ERR" => 11,
                    "WRN" => 12,
                    "DBG" | "TRC" => 15,
                    _ => 14,
                };
                let frame = format!(
                    "<{pri}>{} nats-server[{pid}]: [{level}] {clean}\n",
                    now.format("%b %e %H:%M:%S")
                );
                match self {
                    Self::Udp(s) => s.send(frame.as_bytes()).map(|_| ()),
                    Self::Tcp(s) => s.write_all(frame.as_bytes()),
                    #[cfg(unix)]
                    Self::Local(s) => s.send(frame.as_bytes()).map(|_| ()),
                    _ => Ok(()),
                }
            }
        }
    }
}
struct Runtime {
    options: LogOptions,
    sink: Sink,
}
pub struct Logger {
    mask: AtomicU8,
    runtime: Mutex<Runtime>,
}
impl Logger {
    pub fn open(options: &LogOptions) -> io::Result<Self> {
        Ok(Self {
            mask: AtomicU8::new(options.mask()),
            runtime: Mutex::new(Runtime {
                options: options.clone(),
                sink: Sink::open(options)?,
            }),
        })
    }
    pub fn update(&self, options: &LogOptions, reopen: bool) -> io::Result<()> {
        let mut state = self.runtime.lock().unwrap();
        if !reopen && &state.options == options {
            return Ok(());
        }
        let sink = Sink::open(options)?;
        *state = Runtime {
            options: options.clone(),
            sink,
        };
        self.mask.store(options.mask(), Ordering::Release);
        Ok(())
    }
    pub fn event(&self, level: &str, message: fmt::Arguments<'_>) {
        if level == "DBG" && self.mask.load(Ordering::Relaxed) & DEBUG == 0 {
            return;
        }
        let mut lock = self.runtime.lock().unwrap();
        let Runtime { options, sink } = &mut *lock;
        if let Err(e) = sink.emit(options, level, message) {
            eprintln!("nats-server: log output failed: {e}")
        }
    }
    fn trace_enabled(&self, system: bool) -> bool {
        let flags = self.mask.load(Ordering::Acquire);
        flags & TRACE != 0 && (!system || flags & VERBOSE != 0)
    }
    pub fn advisory(&self, subject: &str) {
        if self.trace_enabled(true) {
            self.event("TRC", format_args!("SYS - ->> [PUB {subject}]"));
        }
    }
    // Only explicitly enabled -V/-VV or trace_headers write published data.
    // The trace length budget applies to the combined header and payload.
    fn message(&self, id: u64, direction: &str, headers: &[u8], payload: &[u8]) {
        let (limit, headers_only) = {
            let r = self.runtime.lock().unwrap();
            (r.options.max_message, r.options.headers)
        };
        let mut bytes = redact_headers(headers);
        if headers_only {
            if bytes.ends_with(b"\r\n\r\n") {
                bytes.truncate(bytes.len() - 4);
            }
            if bytes.is_empty() {
                return;
            }
        }
        let payload = if headers_only { &[][..] } else { payload };
        let total = bytes.len() + payload.len();
        if total == 0 {
            return;
        }
        let max = if limit > 0 { total.min(limit) } else { total };
        bytes.truncate(max);
        bytes.extend_from_slice(&payload[..max - bytes.len()]);
        let text = String::from_utf8_lossy(&bytes);
        let suffix = if max < total { "..." } else { "" };
        self.event(
            "TRC",
            format_args!("cid:{id} - {direction} MSG_PAYLOAD: [{text:?}{suffix}]"),
        );
    }
    pub fn connection(&self, id: u64, system: bool) {
        if self.trace_enabled(system) {
            self.event("TRC", format_args!("cid:{id} - <<- [CONNECT [redacted]]"));
        }
    }
    pub fn outgoing(&self, id: u64, system: bool, bytes: &[u8]) {
        if !self.trace_enabled(system) {
            return;
        }
        let first = bytes
            .split(|c| *c == b'\r' || *c == b'\n')
            .next()
            .unwrap_or_default();
        let line = if first.starts_with(b"INFO ") {
            "INFO [redacted]".into()
        } else {
            String::from_utf8_lossy(first)
        };
        self.event("TRC", format_args!("cid:{id} - ->> [{line}]"));
        if first.starts_with(b"MSG ") || first.starts_with(b"HMSG ") {
            if let Some(body) = bytes
                .get(first.len() + 2..)
                .and_then(|b| b.strip_suffix(b"\r\n"))
            {
                let size = if first.starts_with(b"HMSG ") {
                    let Some(n) = line
                        .split_ascii_whitespace()
                        .rev()
                        .nth(1)
                        .and_then(|n| n.parse::<usize>().ok())
                        .filter(|n| *n <= body.len())
                    else {
                        return;
                    };
                    n
                } else {
                    0
                };
                let (headers, payload) = body.split_at(size);
                self.message(id, "->>", headers, payload);
            }
        }
    }
    pub fn incoming(&self, id: u64, system: bool, cmd: &Command) {
        if !self.trace_enabled(system) {
            return;
        }
        let line = match cmd {
            Command::Ping => "PING".to_string(),
            Command::Pong => "PONG".to_string(),
            Command::Connect(_) => "CONNECT [redacted]".to_string(),
            Command::Sub {
                pattern,
                queue,
                sid,
            } => match queue {
                Some(q) => format!("SUB {pattern} {q} {sid}"),
                None => format!("SUB {pattern} {sid}"),
            },
            Command::Unsub { sid, max } => match max {
                Some(m) => format!("UNSUB {sid} {m}"),
                None => format!("UNSUB {sid}"),
            },
            Command::Ignore => return,
            Command::Pub(p) => {
                let reply = p
                    .reply
                    .as_ref()
                    .map(|r| format!(" {r}"))
                    .unwrap_or_default();
                let control = if p.headers.is_empty() {
                    format!("PUB {}{} {}", p.subject, reply, p.size())
                } else {
                    format!(
                        "HPUB {}{} {} {}",
                        p.subject,
                        reply,
                        p.headers.len(),
                        p.size()
                    )
                };
                self.event("TRC", format_args!("cid:{id} - <<- [{control}]"));
                self.message(id, "<<-", &p.headers, &p.payload);
                return;
            }
        };
        self.event("TRC", format_args!("cid:{id} - <<- [{line}]"));
    }
}

/// Do not turn a protocol trace into a dump of authentication headers.
/// A trace can still expose application data; opt in only for controlled traffic.
fn redact_headers(raw: &[u8]) -> Vec<u8> {
    if raw.is_empty() {
        return vec![];
    }
    let mut out = Vec::with_capacity(raw.len());
    for (i, line) in raw.split_inclusive(|b| *b == b'\n').enumerate() {
        let trimmed = line.strip_suffix(b"\n").unwrap_or(line);
        let trimmed = trimmed.strip_suffix(b"\r").unwrap_or(trimmed);
        if trimmed.is_empty() || i == 0 && trimmed == b"NATS/1.0" {
            out.extend_from_slice(line);
            continue;
        }
        if !trimmed[0].is_ascii_whitespace() {
            if let Some(index) = trimmed.iter().position(|byte| *byte == b':') {
                let key = &trimmed[..index];
                let name: String = key
                    .iter()
                    .filter(|b| b.is_ascii_alphanumeric())
                    .map(|b| b.to_ascii_lowercase() as char)
                    .collect();
                if !name.is_empty() && key.iter().all(|b| b.is_ascii_graphic()) {
                    let private = [
                        "authorization",
                        "authentication",
                        "jwt",
                        "bearer",
                        "password",
                        "passwd",
                        "token",
                        "cookie",
                        "apikey",
                        "privatekey",
                        "credential",
                        "signature",
                        "secret",
                        "accesskey",
                        "sessionid",
                        "xauth",
                        "natsauth",
                        "xsrf",
                        "csrf",
                        "nonce",
                    ];
                    if !private.iter().any(|n| name.contains(n))
                        && !matches!(&*name, "auth" | "pass" | "sig" | "key")
                    {
                        out.extend_from_slice(line);
                        continue;
                    }
                    out.extend_from_slice(key);
                    out.extend_from_slice(b": ");
                }
            }
        }
        // Also discard invalid and folded lines, which can continue a secret.
        out.extend_from_slice(b"[redacted]\r\n");
    }
    out
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn private_headers_are_redacted_but_ordinary_metadata_is_retained() {
        let ordinary = b"NATS/1.0\r\nTrace-Tag: ordinary\r\n\r\n";
        assert_eq!(redact_headers(ordinary), ordinary);
        for name in [
            "Authorization",
            "aUtHoriZation",
            "Proxy-Authorization",
            "Cookie",
            "X-API-Key",
            "Nats-Token",
            "Oauth-Credential",
            "SESSION_id",
            "User-Password",
            "X-Custom-Secret",
        ] {
            let bytes = format!(
                "NATS/1.0\r\n{name}: private\r\n folded-private\r\nTrace-Tag: ordinary\r\n\r\n"
            );
            let out = String::from_utf8(redact_headers(bytes.as_bytes())).unwrap();
            assert!(out.contains("Trace-Tag: ordinary"));
            assert!(!out.contains("private"));
        }
    }
}
