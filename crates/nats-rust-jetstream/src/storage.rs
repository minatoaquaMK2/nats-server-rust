// SPDX-License-Identifier: Apache-2.0
//! A separate on-disk format. Do not write to an upstream JetStream directory.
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
const FORMAT: &str = "native-rust-jetstream-1";
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Image {
    format: String,
    state: State,
}
pub(crate) struct Store {
    dir: PathBuf,
    _lock: File,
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
impl Store {
    pub fn open(root: &Path) -> io::Result<(Self, State)> {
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
        Ok((Self { dir, _lock: l }, state))
    }
    pub(crate) fn scratch(&self) -> io::Result<File> {
        tempfile::tempfile_in(&self.dir)
    }
    pub fn save(&self, state: &State) -> io::Result<()> {
        let mut durable = state.files();
        for stream in durable.streams.values_mut() {
            stream
                .consumers
                .retain(|_, c| c.config["durable_name"].is_string());
        }
        let tmp = self.dir.join("state.new");
        let file = options().truncate(true).open(&tmp)?;
        let mut buf = BufWriter::new(file);
        serde_json::to_writer(
            &mut buf,
            &Image {
                format: FORMAT.into(),
                state: durable,
            },
        )
        .map_err(io::Error::other)?;
        buf.flush()?;
        buf.get_ref().sync_all()?;
        drop(buf);
        fs::rename(&tmp, self.dir.join("state.json"))?;
        sync_dir(&self.dir)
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
