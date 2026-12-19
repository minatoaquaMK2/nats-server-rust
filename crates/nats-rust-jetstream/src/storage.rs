// SPDX-License-Identifier: Apache-2.0
//! Native by default. A Linux takeover requires a sealed, pinned upstream checkpoint.
//! Serialize file streams and durable consumers to a temporary image, fsync,
//! rename atomically, then sync the containing directory before any positive ack.
//! This trades write amplification for a small and auditable failure boundary.
use crate::State;
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
};
#[cfg(target_os = "linux")]
pub(crate) mod go_file;
#[cfg(target_os = "linux")]
pub mod handoff;
#[cfg(target_os = "linux")]
enum Mode {
    Native,
    Handoff(Box<handoff::Binding>),
    Go(Box<go_file::Writer>),
}
const FORMAT: &str = "native-rust-jetstream-1";
pub const RECEIPT: &str = ".nats-handoff";
pub const NAMESPACE: &str = "handoff-v1";
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    format: String,
    state: State,
}
pub(crate) struct Store {
    dir: PathBuf,
    _lock: File,
    #[cfg(target_os = "linux")]
    mode: Mode,
}
fn options() -> OpenOptions {
    let mut o = OpenOptions::new();
    o.write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(0o600);
    }
    o
}
fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}
// Embedders can open the account directly without passing the broker guard.
// Reject even a dangling marker before creating a writable parallel namespace.
fn unbound(root: &Path) -> io::Result<()> {
    let absent = |path: PathBuf| match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "a handoff store requires its bound opener",
        )),
    };
    #[cfg(target_os = "linux")]
    {
        go_file::reject_parallel(root)?;
        if let Some(accounts) = root.parent().filter(|p| p.ends_with("jetstream-rust")) {
            if let Some(base) = accounts.parent() {
                go_file::reject_parallel(base)?;
            }
        }
    }
    absent(root.join(NAMESPACE))?;
    absent(root.join(RECEIPT))?;
    if root.ends_with("jetstream-rust/$G") {
        if let Some(base) = root.parent().and_then(Path::parent) {
            absent(base.join(RECEIPT))?;
        }
    }
    Ok(())
}

impl Store {
    pub fn open(root: &Path) -> io::Result<(Self, State)> {
        unbound(root)?;
        let dir = root.join("rust-jetstream-v1");
        fs::create_dir_all(&dir)?;
        sync_dir(root)?;
        let l = options()
            .read(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        FileExt::try_lock_exclusive(&l).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("JetStream store already in use or lock failed: {e}"),
            )
        })?;
        let state = match File::open(dir.join("state.json")) {
            Ok(f) => {
                let image: Image =
                    serde_json::from_reader(BufReader::new(f)).map_err(io::Error::other)?;
                if image.format != FORMAT || !image.state.valid_image() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "incompatible JetStream snapshot",
                    ));
                }
                image.state
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => State::default(),
            Err(e) => return Err(e),
        };
        Ok((
            Self {
                dir,
                _lock: l,
                #[cfg(target_os = "linux")]
                mode: Mode::Native,
            },
            state,
        ))
    }
    pub(crate) fn scratch(&self) -> io::Result<File> {
        tempfile::tempfile_in(&self.dir)
    }
    pub(crate) fn is_go(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            matches!(self.mode, Mode::Go(_))
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    pub(crate) fn validate_unchanged(&self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if let Mode::Go(writer) = &self.mode {
            writer.validate(&self.dir, &self._lock, None)?;
        }
        Ok(())
    }

    pub fn save(&mut self, state: &State) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if let Mode::Go(writer) = &mut self.mode {
            return writer.save(&self.dir, &self._lock, state);
        }
        let mut durable = state.files();
        for stream in durable.streams.values_mut() {
            stream
                .consumers
                .retain(|_, c| c.config["durable_name"].is_string());
        }
        let tmp = self.dir.join("state.new");
        #[cfg(target_os = "linux")]
        let file = if let Mode::Handoff(binding) = &self.mode {
            binding.prepare(&self._lock, &tmp)?
        } else {
            options().truncate(true).open(&tmp)?
        };
        #[cfg(not(target_os = "linux"))]
        let file = options().truncate(true).open(&tmp)?;
        let mut buf = BufWriter::new(file);
        let image = Image {
            format: FORMAT.into(),
            state: durable,
        };
        #[cfg(target_os = "linux")]
        let target = if let Mode::Handoff(binding) = &self.mode {
            binding.encode(&image, &mut buf)?;
            "state.bin"
        } else {
            serde_json::to_writer(&mut buf, &image).map_err(io::Error::other)?;
            "state.json"
        };
        #[cfg(not(target_os = "linux"))]
        let target = {
            serde_json::to_writer(&mut buf, &image).map_err(io::Error::other)?;
            "state.json"
        };
        buf.flush()?;
        buf.get_ref().sync_all()?;
        drop(buf);
        #[cfg(all(test, target_os = "linux"))]
        self.crash_at(81);
        fs::rename(&tmp, self.dir.join(target))?;
        sync_dir(&self.dir)?;
        #[cfg(all(test, target_os = "linux"))]
        self.crash_at(82);
        #[cfg(target_os = "linux")]
        if let Mode::Handoff(binding) = &mut self.mode {
            binding.committed(&self._lock)?;
        }
        Ok(())
    }

    #[cfg(all(test, target_os = "linux"))]
    fn crash_at(&self, code: i32) {
        if matches!(self.mode, Mode::Handoff(_))
            && std::env::var("TEST_HANDOFF_EXIT").ok() == Some(code.to_string())
        {
            std::process::exit(code);
        }
    }
}
pub(crate) mod wire_bytes {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde::{Deserialize, Deserializer, Serializer};
    pub(crate) fn serialize<S: Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(b))
    }
    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(d)?)
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn native_engine_wont_build_a_parallel_store_beside_go() {
    let lab = tempfile::tempdir().unwrap();
    let root = lab.path();
    let data = root.join("jetstream/$G/streams/CASE/msgs");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("1.blk"), b"protected").unwrap();
    for dir in [root.to_owned(), root.join("jetstream-rust/$G")] {
        assert!(
            crate::Engine::open(&dir).is_err(),
            "opened {}",
            dir.display()
        );
        assert!(!dir.join("rust-jetstream-v1").exists());
    }
    assert_eq!(fs::read(data.join("1.blk")).unwrap(), b"protected");
}
