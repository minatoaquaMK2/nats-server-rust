//! Explicit, single-process server management. No PID guessing, group signals
//! or pidfile globs. The target must be another instance of this executable.
#[cfg(target_os = "linux")]
pub fn dispatch(expr: &str) -> Result<(), String> {
    use rustix::process::{pidfd_open, pidfd_send_signal, Pid, PidfdFlags, Signal};
    use std::{fs, io::Read, os::unix::fs::MetadataExt};
    let (action, target) = expr
        .split_once('=')
        .ok_or("signal requires an explicit PID or pidfile")?;
    let sig = match action {
        "stop" => Signal::KILL,
        "quit" => Signal::INT,
        "term" => Signal::TERM,
        "reopen" => Signal::USR1,
        "ldm" => Signal::USR2,
        "reload" => Signal::HUP,
        _ => return Err("unknown signal command".into()),
    };
    if target.is_empty() || target.contains('*') {
        return Err("exactly one explicit PID or pidfile required".into());
    }
    let raw = if target.as_bytes().iter().all(u8::is_ascii_digit) {
        target.to_owned()
    } else {
        let meta = fs::metadata(target).map_err(|_| "invalid pidfile")?;
        if !meta.is_file() || meta.len() > 64 {
            return Err("invalid pidfile".into());
        }
        let mut buf = String::new();
        fs::File::open(target)
            .and_then(|f| f.take(65).read_to_string(&mut buf))
            .map_err(|_| "cannot read pidfile")?;
        buf.trim().to_owned()
    };
    let id = raw.parse::<i32>().map_err(|_| "invalid PID")?;
    if id <= 1 || id as u32 == std::process::id() {
        return Err("expected another server PID greater than one".into());
    }
    let pid = Pid::from_raw(id).ok_or("invalid PID")?;
    let fd = pidfd_open(pid, PidfdFlags::empty())
        .map_err(|e| format!("cannot open target process: {e}"))?;
    let this = fs::metadata("/proc/self/exe").map_err(|_| "cannot verify executable identity")?;
    let peer =
        fs::metadata(format!("/proc/{id}/exe")).map_err(|_| "cannot verify target executable")?;
    if (this.dev(), this.ino()) != (peer.dev(), peer.ino()) {
        return Err("refusing to signal another executable".into());
    }
    pidfd_send_signal(&fd, sig).map_err(|e| format!("signal failed: {e}"))
}
#[cfg(not(target_os = "linux"))]
pub fn dispatch(_: &str) -> Result<(), String> {
    Err("explicit server control requires Linux pidfds".into())
}
