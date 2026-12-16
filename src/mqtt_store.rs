//! Rust-only per-account retained-message snapshots, not upstream JetStream
//! files. Persist through atomic replacement before acknowledging a retained
//! publish. A restart accepts complete records only, never partial temp files.
use base64::{engine::general_purpose::STANDARD, Engine as _};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

#[derive(Clone)]
pub(super) struct Record {
    pub account: String,
    pub subject: String,
    pub payload: Bytes,
    pub qos: u8,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    account: String,
    subject: String,
    qos: u8,
    payload: String,
}

pub(super) struct Store {
    dir: PathBuf,
    accounts: BTreeMap<String, BTreeMap<String, Record>>,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid MQTT retained store")
}

fn name(r: &Record) -> String {
    let mut hash = Sha256::new();
    hash.update((r.account.len() as u64).to_be_bytes());
    hash.update(r.account.as_bytes());
    hash.update(r.subject.as_bytes());
    format!("{:x}.json", hash.finalize())
}

impl Store {
    pub fn open(root: &Path, max_payload: usize) -> io::Result<Self> {
        let dir = root.join("mqtt-rust-v1");
        if dir.is_symlink() {
            return Err(invalid());
        }
        fs::create_dir_all(&dir)?;
        let mut store = Self {
            dir,
            accounts: BTreeMap::new(),
        };
        for file in fs::read_dir(&store.dir)? {
            let file = file?;
            let path = file.path();
            if !file.file_type()?.is_file() {
                return Err(invalid());
            }
            if path.extension().is_some_and(|s| s == "tmp") {
                continue;
            }
            if file.metadata()?.len()
                > (max_payload.saturating_mul(2).saturating_add(1 << 20)) as u64
            {
                return Err(invalid());
            }
            let s: Snapshot = serde_json::from_reader(File::open(path)?).map_err(|_| invalid())?;
            let record = Record {
                account: s.account,
                subject: s.subject,
                qos: s.qos,
                payload: STANDARD.decode(s.payload).map_err(|_| invalid())?.into(),
            };
            if record.qos > 2
                || record.payload.len() > max_payload
                || record.payload.is_empty()
                || !crate::subject::valid(&record.subject, true)
                || file.file_name().to_str() != Some(&name(&record))
            {
                return Err(invalid());
            }
            store.apply(record);
        }
        Ok(store)
    }

    pub fn account(&self, account: &str) -> impl Iterator<Item = &Record> {
        self.accounts
            .get(account)
            .into_iter()
            .flat_map(|map| map.values())
    }

    fn apply(&mut self, record: Record) {
        let account = self.accounts.entry(record.account.clone()).or_default();
        if record.payload.is_empty() {
            account.remove(&record.subject);
        } else {
            account.insert(record.subject.clone(), record);
        }
    }

    pub async fn update(&mut self, record: Record) -> io::Result<()> {
        let dir = self.dir.clone();
        let snapshot = record.clone();
        tokio::task::spawn_blocking(move || save(&dir, &snapshot)).await??;
        self.apply(record);
        Ok(())
    }
}

fn save(dir: &Path, record: &Record) -> io::Result<()> {
    let path = dir.join(name(record));
    if record.payload.is_empty() {
        match fs::remove_file(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            result => result?,
        }
    } else {
        let snapshot = Snapshot {
            account: record.account.clone(),
            subject: record.subject.clone(),
            qos: record.qos,
            payload: STANDARD.encode(&record.payload),
        };
        let tmp = dir.join(format!("{:032x}.tmp", rand::random::<u128>()));
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut f = options.open(&tmp)?;
        serde_json::to_writer(&mut f, &snapshot)?;
        f.flush()?;
        f.sync_all()?;
        drop(f);
        fs::rename(tmp, path)?;
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(())
}
