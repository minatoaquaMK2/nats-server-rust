// SPDX-License-Identifier: Apache-2.0
//! Bounded, connection-owned public JetStream transfers. Native-v1 and the
//! supported Go S2/NATSARC1 subset have distinct on-wire magic.
use super::*;
use crate::restore_gate::{may_commit_restore, MAX_RESTORE_BYTES, MIN_RESTORE_BYTES};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufReader, Read, Seek, SeekFrom, Write},
    time::{Duration, Instant},
};

const MAGIC: &[u8; 8] = b"NRJSNP01";
const PREFIX: &str = "$JS.SNAPSHOT.";
const HEADER: u64 = 48;
const MAX_ARCHIVE: u64 = MAX_RESTORE_BYTES;
const MAX_ENTRIES: usize = 65_536;
const MAX_SESSIONS: usize = 4;
const MAX_CHUNK: usize = 1024 * 1024;
const WINDOW_CAP: usize = 512 * 1024;
const IDLE: Duration = Duration::from_secs(5);
const START_IDLE: Duration = Duration::from_secs(2);
const TOTAL: Duration = Duration::from_secs(120);
const SNAPSHOT: &str = "stream_snapshot";
const RESTORE: &str = "stream_restore";
const CREATE: &str = "stream_create";

#[derive(Default)]
pub(crate) struct Transfers {
    downloads: BTreeMap<String, Download>,
    uploads: BTreeMap<String, Upload>,
}
struct Download {
    owner: u64,
    recipient: u64,
    subject: String,
    file: File,
    left: u64,
    chunk: usize,
    slots: usize,
    next: u64,
    inflight: BTreeMap<u64, usize>,
    interested: bool,
    seen: bool,
    idle: Instant,
    total: Instant,
}
struct Upload {
    owner: u64,
    name: String,
    config: Value,
    state: Counts,
    file: File,
    received: u64,
    idle: Instant,
    total: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Counts {
    messages: u64,
    first_seq: u64,
    last_seq: u64,
}
impl Counts {
    fn from_request(v: &Value) -> Option<Self> {
        let c = Self {
            messages: v.get("messages").or_else(|| v.get("msgs"))?.as_u64()?,
            first_seq: v["first_seq"].as_u64()?,
            last_seq: v["last_seq"].as_u64()?,
        };
        if c.messages > MAX_ENTRIES as u64
            || c.first_seq > c.last_seq.saturating_add(1)
            || c.messages > c.last_seq.saturating_sub(c.first_seq).saturating_add(1)
            || c.last_seq == u64::MAX
            || (c.first_seq == 0 && (c.last_seq != 0 || c.messages != 0))
            || (c.messages == 0 && c.first_seq != 0 && c.first_seq != c.last_seq + 1)
        {
            return None;
        }
        Some(c)
    }
    fn stream(s: &Stream) -> Self {
        Self {
            messages: s.messages.len() as u64,
            first_seq: s.first(),
            last_seq: s.seq,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DownloadRequest {
    deliver_subject: String,
    #[serde(default)]
    chunk_size: i64,
    #[serde(default)]
    window_size: i64,
    #[serde(default)]
    no_consumers: bool,
    #[serde(default)]
    jsck: bool,
    #[serde(default)]
    archive_format: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadRequest {
    config: Value,
    state: Value,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    name: String,
    stream: Stream,
}

fn submit(kind: &str, owner: u64, reply: &str, result: Answer<Value>) -> Outcome {
    let mut v = result.unwrap_or_else(|e| crate::minimum::envelope(kind, e));
    v["type"] = json!(format!("io.nats.jetstream.api.v1.{kind}_response"));
    Outcome::single(Message {
        target_client: owner,
        ..Message::json(reply, v)
    })
}
fn targeted(owner: u64, subject: &str) -> Message {
    Message {
        subject: subject.into(),
        target_client: owner,
        ..Message::default()
    }
}
fn target_status(owner: u64, subject: &str, status: &str) -> Message {
    Message {
        target_client: owner,
        ..Message::status(subject, status)
    }
}
fn full() -> Value {
    err(503, 10077, "snapshot transfer capacity exceeded")
}
fn bad_request() -> Value {
    err(400, 10003, "bad snapshot request")
}
fn unsupported() -> Value {
    err(
        503,
        10062,
        "snapshot profile not supported by native file streams",
    )
}
fn existing() -> Value {
    err(400, 10130, "stream name already in use, cannot restore")
}
fn invalid_archive() -> Value {
    err(
        500,
        10062,
        "restore failed: unreadable or incompatible archive",
    )
}
fn token() -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    URL_SAFE_NO_PAD.encode(rand::random::<[u8; 18]>())
}

impl Transfers {
    fn available(&self) -> bool {
        self.downloads.len() + self.uploads.len() < MAX_SESSIONS
    }
    pub fn disconnect(&mut self, owner: u64) {
        self.downloads
            .retain(|_, t| t.owner != owner && t.recipient != owner);
        self.uploads.retain(|_, t| t.owner != owner);
    }
    pub fn refresh(&mut self, mut interest: impl FnMut(u64, &str) -> bool) {
        for d in self.downloads.values_mut() {
            d.interested = interest(d.recipient, &d.subject);
        }
    }
    fn download(
        &mut self,
        owner: u64,
        store: &Store,
        name: &str,
        s: &Stream,
        req: DownloadRequest,
        receiver: impl FnOnce(&str) -> Option<u64>,
    ) -> Answer<Value> {
        if !subject::valid(&req.deliver_subject)
            || req.deliver_subject.contains(['*', '>'])
            || req.deliver_subject.starts_with('$')
            || req.deliver_subject.len() > 1024
        {
            return Err(err(400, 10015, "deliver subject not valid"));
        }
        let recipient = receiver(&req.deliver_subject).ok_or_else(|| {
            err(
                400,
                10015,
                "snapshot deliver subject has ambiguous receivers",
            )
        })?;
        if !self.available()
            || self
                .downloads
                .values()
                .any(|d| d.recipient == recipient && d.subject == req.deliver_subject)
        {
            return Err(full());
        }
        let chunk = if req.chunk_size == 0 {
            128 * 1024
        } else {
            req.chunk_size.clamp(1024, MAX_CHUNK as i64) as usize
        };
        let requested = if req.window_size == 0 {
            8 * 1024 * 1024
        } else {
            req.window_size.clamp(1024, 32 * 1024 * 1024) as usize
        };
        let slots = requested.min(WINDOW_CAP).max(chunk) / chunk;
        // Current native format snapshots supported file streams only.
        if !archive_profile(s) {
            return Err(unsupported());
        }
        let mut stream = s.clone();
        stream
            .consumers
            .retain(|_, c| !req.no_consumers && c.config["durable_name"].is_string());
        let _check_messages = req.jsck; // integrity validation is mandatory whether requested or not.
        if !valid_archive(name, &stream) {
            return Err(invalid_archive());
        }
        let image = Archive {
            name: name.to_owned(),
            stream,
        };
        let (file, bytes) = match req.archive_format.as_deref() {
            None if crate::go_snapshot::supports(&image.stream) => {
                crate::go_snapshot::write(&image.stream, store).map_err(|_| invalid_archive())?
            }
            None | Some("native-v1") => encode(&image, store).map_err(|_| full())?,
            Some("go-v2.15.4") => {
                if !crate::go_snapshot::supports(&image.stream) {
                    return Err(err(400,10063,"Go archive requires a supported non-expiring limits file stream and portable pull durables; use no_consumers to omit other consumers"));
                }
                crate::go_snapshot::write(&image.stream, store).map_err(|_| invalid_archive())?
            }
            _ => return Err(err(400, 10063, "snapshot archive format not supported")),
        };
        let t = Instant::now();
        let key = format!("{PREFIX}ACK.{name}.{}", token());
        self.downloads.insert(
            key,
            Download {
                owner,
                recipient,
                subject: req.deliver_subject,
                file,
                left: bytes,
                chunk,
                slots,
                next: 1,
                inflight: BTreeMap::new(),
                interested: false,
                seen: false,
                idle: t + START_IDLE,
                total: t + TOTAL,
            },
        );
        let info = s.info(now());
        Ok(json!({"config":info["config"],"state":info["state"]}))
    }
    fn upload(
        &mut self,
        owner: u64,
        store: &Store,
        name: &str,
        config: Value,
        state: Counts,
    ) -> Answer<Value> {
        if !self.available() {
            return Err(full());
        }
        if self.uploads.values().any(|u| u.name == name) {
            return Err(existing());
        }
        let key = format!("{PREFIX}RESTORE.{name}.{}", token());
        let file = store.scratch().map_err(|_| full())?;
        let t = Instant::now();
        self.uploads.insert(
            key.clone(),
            Upload {
                owner,
                name: name.into(),
                config,
                state,
                file,
                received: 0,
                idle: t + IDLE,
                total: t + TOTAL,
            },
        );
        Ok(json!({"deliver_subject":key}))
    }
    fn ack(&mut self, owner: u64, path: &str, headers: &[u8], data: &[u8]) -> Outcome {
        let Some((base, seq)) = path.rsplit_once('.') else {
            return Outcome::default();
        };
        let Some((token, size)) = base.rsplit_once('.') else {
            return Outcome::default();
        };
        let Some(d) = self
            .downloads
            .get_mut(token)
            .filter(|d| d.recipient == owner)
        else {
            return Outcome::default();
        };
        if data.is_empty() && headers.is_empty() {
            if let (Ok(seq), Ok(size)) = (seq.parse::<u64>(), size.parse::<usize>()) {
                if d.inflight.get(&seq) == Some(&size) {
                    d.inflight.remove(&seq);
                    d.idle = Instant::now() + IDLE;
                }
            }
        }
        Outcome::handled()
    }
    pub fn poll(&mut self) -> Vec<Message> {
        let mut out = vec![];
        let t = Instant::now();
        self.uploads.retain(|_, u| t < u.idle && t < u.total);
        self.downloads.retain(|key, d| {
            if t >= d.total || t >= d.idle {
                if d.interested {
                    out.push(target_status(
                        d.recipient,
                        &d.subject,
                        "408 No Flow Response",
                    ));
                }
                return false;
            }
            if !d.interested {
                return !d.seen;
            }
            d.seen = true;
            // No socket blocking: fill a bounded window, then wait for exact
            // acknowledgements. EOF follows the final acknowledged data.
            while d.inflight.len() < d.slots && d.left > 0 {
                let size = (d.left as usize).min(d.chunk);
                let mut data = vec![0; size];
                if d.file.read_exact(&mut data).is_err() {
                    out.push(target_status(
                        d.recipient,
                        &d.subject,
                        "500 Snapshot Read Failed",
                    ));
                    return false;
                }
                let seq = d.next;
                d.next += 1;
                d.left -= size as u64;
                d.inflight.insert(seq, size);
                d.idle = t + IDLE;
                out.push(Message {
                    payload: data,
                    reply: Some(format!("{key}.{size}.{seq}")),
                    ..targeted(d.recipient, &d.subject)
                });
            }
            if d.left == 0 && d.inflight.is_empty() {
                out.push(target_status(d.recipient, &d.subject, "204"));
                false
            } else {
                true
            }
        });
        out
    }
}

impl Engine {
    pub fn is_transfer_frame(subject: &str) -> bool {
        fn key(path: &str) -> bool {
            path.split_once('.').is_some_and(|(name, nonce)| {
                subject::valid_name(name)
                    && nonce.len() == 24
                    && nonce
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
            })
        }
        if let Some(path) = subject.strip_prefix("$JS.SNAPSHOT.RESTORE.") {
            return key(path);
        }
        if let Some(path) = subject.strip_prefix("$JS.SNAPSHOT.ACK.") {
            return path.rsplit_once('.').is_some_and(|(base, idx)| {
                base.rsplit_once('.').is_some_and(|(k, size)| {
                    key(k)
                        && !idx.is_empty()
                        && !size.is_empty()
                        && idx.bytes().all(|b| b.is_ascii_digit())
                        && size.bytes().all(|b| b.is_ascii_digit())
                })
            });
        }
        false
    }
    pub fn refresh_transfer_interest(&mut self, interest: impl FnMut(u64, &str) -> bool) {
        self.transfers.refresh(interest);
    }
    pub fn transfer_disconnect(&mut self, owner: u64) {
        self.transfers.disconnect(owner);
    }
    pub(crate) fn transfer(
        &mut self,
        owner: u64,
        path: &str,
        reply: Option<&str>,
        headers: &[u8],
        payload: &[u8],
        receiver: impl FnOnce(&str) -> Option<u64>,
    ) -> Option<Outcome> {
        if path.starts_with("$JS.SNAPSHOT.ACK.") {
            return Some(self.transfers.ack(owner, path, headers, payload));
        }
        if path.starts_with("$JS.SNAPSHOT.RESTORE.") {
            return Some(self.restore_chunk(owner, path, reply, headers, payload));
        }
        let (kind, name) = if let Some(name) = path.strip_prefix("$JS.API.STREAM.SNAPSHOT.") {
            (SNAPSHOT, name)
        } else if let Some(name) = path.strip_prefix("$JS.API.STREAM.RESTORE.") {
            (RESTORE, name)
        } else {
            return None;
        };
        let Some(r) =
            reply.filter(|r| subject::valid(r) && !r.contains(['*', '>']) && !r.starts_with('$'))
        else {
            return Some(Outcome::handled());
        };
        self.api_total += 1;
        let result = if crate::minimum::rejects(headers) {
            Err(crate::minimum::error())
        } else if !subject::valid_name(name) || payload.is_empty() || payload.len() > 256 * 1024 {
            Err(bad_request())
        } else if self.fault.is_some() {
            Err(err(503, 10077, "JetStream store unavailable"))
        } else if self.store.is_go() {
            Err(err(
                400,
                10003,
                "archive operations disabled for Go FileStore writes",
            ))
        } else if kind == SNAPSHOT {
            serde_json::from_slice::<DownloadRequest>(payload)
                .map_err(|_| err(400, 10025, "invalid JSON"))
                .and_then(|req| {
                    self.state
                        .streams
                        .get(name)
                        .ok_or_else(|| err(404, 10059, "stream not found"))
                        .and_then(|s| {
                            self.transfers
                                .download(owner, &self.store, name, s, req, receiver)
                        })
                })
        } else {
            self.prepare_restore(owner, name, payload)
        };
        if result.is_err() {
            self.api_errors += 1;
        }
        Some(submit(kind, owner, r, result))
    }
    fn prepare_restore(&mut self, owner: u64, name: &str, payload: &[u8]) -> Answer<Value> {
        let mut req: UploadRequest =
            serde_json::from_slice(payload).map_err(|_| err(400, 10025, "invalid JSON"))?;
        let Some(cfg) = req.config.as_object_mut() else {
            return Err(bad_request());
        };
        cfg.entry("name").or_insert_with(|| json!(name));
        if req.config["name"] != name {
            return Err(err(
                400,
                10056,
                "stream name in subject does not match request",
            ));
        }
        let config = config::stream(name, &req.config)?;
        if !profile_config(&config) {
            return Err(unsupported());
        }
        let count = Counts::from_request(&req.state).ok_or_else(bad_request)?;
        self.check_destination(name, &config)?;
        self.transfers
            .upload(owner, &self.store, name, config, count)
    }
    fn check_destination(&self, name: &str, config: &Value) -> Answer<()> {
        if self.state.streams.contains_key(name) {
            return Err(existing());
        }
        if let Some(patterns) = config["subjects"].as_array() {
            if self.state.streams.values().any(|s| {
                s.subjects().any(|existing| {
                    patterns
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|p| subject::overlaps(existing, p))
                })
            }) {
                return Err(err(400, 10065, "subjects overlap with an existing stream"));
            }
        }
        Ok(())
    }
    fn restore_chunk(
        &mut self,
        owner: u64,
        path: &str,
        reply: Option<&str>,
        headers: &[u8],
        payload: &[u8],
    ) -> Outcome {
        if self
            .transfers
            .uploads
            .get(path)
            .is_none_or(|u| u.owner != owner)
        {
            return Outcome::default();
        }
        let mut u = self
            .transfers
            .uploads
            .remove(path)
            .expect("same-lock owner check");
        let Some(r) =
            reply.filter(|r| subject::valid(r) && !r.contains(['*', '>']) && !r.starts_with('$'))
        else {
            return Outcome::handled();
        };
        let t = Instant::now();
        if t >= u.idle || t >= u.total || self.fault.is_some() || !headers.is_empty() {
            return submit(CREATE, owner, r, Err(invalid_archive()));
        }
        if payload.is_empty() {
            let restored = self.commit_restore(u);
            submit(CREATE, owner, r, restored)
        } else {
            if payload.len() > MAX_CHUNK
                || u.received.saturating_add(payload.len() as u64) > MAX_ARCHIVE
            {
                return submit(CREATE, owner, r, Err(full()));
            }
            if u.file.write_all(payload).is_err() {
                return submit(CREATE, owner, r, Err(full()));
            }
            u.received += payload.len() as u64;
            u.idle = t + IDLE;
            self.transfers.uploads.insert(path.into(), u);
            Outcome::single(targeted(owner, r))
        }
    }
    fn commit_restore(&mut self, mut u: Upload) -> Answer<Value> {
        let destination = self.check_destination(&u.name, &u.config);
        let validated = destination.as_ref().ok().and_then(|()| {
            decode_archive(&u.name, &u.config, &mut u.file, u.received)
                .ok()
                .filter(|image| {
                    image.name == u.name
                        && image.stream.config == u.config
                        && Counts::stream(&image.stream) == u.state
                        && valid_archive(&u.name, &image.stream)
                })
        });
        if !may_commit_restore(validated.is_some(), destination.is_ok(), u.received) {
            return Err(destination.err().unwrap_or_else(invalid_archive));
        }
        let mut image = validated.ok_or_else(invalid_archive)?;
        let restored_at = now();
        for c in image.stream.consumers.values_mut() {
            c.pause = crate::pause::Clock::from_config(&c.config, restored_at);
            c.reset_replay(image.stream.seq);
            c.reset_pull_idle_jitter();
        }
        let response = image.stream.info(restored_at);
        // Externally visible admission happens only after save has made the
        // whole file image durable, under the same account/broker lock.
        let before = self.state.files();
        self.state.streams.insert(u.name, image.stream);
        if !self.persist(before) {
            return Err(err(503, 10077, "JetStream store unavailable"));
        }
        Ok(response)
    }
}

fn profile_config(c: &Value) -> bool {
    c["storage"] == "file"
        && c["mirror"].is_null()
        && c["sources"].is_null()
        && c["subject_transform"].is_null()
        && c["num_replicas"] == 1
        && c["retention"] == "limits"
}

fn archive_profile(s: &Stream) -> bool {
    profile_config(&s.config)
        && s.messages.len() <= MAX_ENTRIES
        && s.consumers.len() <= 1024
        && s.dedup.len() <= MAX_ENTRIES
        && s.bytes() <= MAX_ARCHIVE
}
fn valid_archive(name: &str, s: &Stream) -> bool {
    let limit = |key: &str| s.config[key].as_u64().unwrap_or(u64::MAX);
    let start = s.config["first_seq"].as_u64().unwrap_or(1);
    let floor = s.messages.keys().next().copied().unwrap_or(start);
    let mut per_subject = BTreeMap::new();
    archive_profile(s)
        && s.seq != u64::MAX
        && s.seq >= start.saturating_sub(1)
        && s.messages.len() as u64 <= limit("max_msgs")
        && s.consumers.len() as u64 <= limit("max_consumers")
        && s.bytes() <= limit("max_bytes")
        && config::stream(name, &s.config).is_ok_and(|cfg| cfg == s.config)
        && s.messages.iter().all(|(&seq, m)| {
            let count = per_subject.entry(m.subject.as_str()).or_insert(0u64);
            *count += 1;
            seq != 0
                && seq <= s.seq
                && seq >= start
                && m.time > 0
                && (m.headers.len() + m.data.len()) as u64 <= limit("max_msg_size")
                && m.headers.len() + m.data.len() <= MAX_CHUNK
                && *count <= limit("max_msgs_per_subject")
                && subject::valid(&m.subject)
                && !m.subject.contains(['*', '>'])
                && s.matches(&m.subject)
                && (m.ttl == 0 || s.config["allow_msg_ttl"] == true)
        })
        && s.dedup
            .iter()
            .all(|(id, (seq, time))| !id.is_empty() && *seq >= start && *seq <= s.seq && *time > 0)
        && s.consumers.iter().all(|(key, c)| {
            c.config["durable_name"] == *key
                && config::consumer(key, &c.config).is_ok_and(|cfg| cfg == c.config)
                && c.valid_for_snapshot(s.seq, floor)
        })
}

struct DigestWriter<'a> {
    file: &'a mut File,
    len: u64,
    sha: Sha256,
}
impl Write for DigestWriter<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.len + buf.len() as u64 > MAX_ARCHIVE - HEADER {
            return Err(io::Error::other("snapshot archive bound exceeded"));
        }
        self.file.write_all(buf)?;
        self.sha.update(buf);
        self.len += buf.len() as u64;
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
fn encode(image: &Archive, store: &Store) -> io::Result<(File, u64)> {
    let mut file = store.scratch()?;
    file.seek(SeekFrom::Start(HEADER))?;
    let mut w = DigestWriter {
        file: &mut file,
        len: 0,
        sha: Sha256::new(),
    };
    // Buffered writes avoid one syscall per JSON token, with a hard byte
    // limit enforced at the underlying writer.
    {
        let mut b = io::BufWriter::new(&mut w);
        serde_json::to_writer(&mut b, image).map_err(io::Error::other)?;
        b.flush()?;
    }
    let n = w.len;
    let sum = w.sha.finalize();
    file.seek(SeekFrom::Start(0))?;
    file.write_all(MAGIC)?;
    file.write_all(&n.to_le_bytes())?;
    file.write_all(&sum)?;
    file.seek(SeekFrom::Start(0))?;
    Ok((file, HEADER + n))
}
fn decode(file: &mut File, len: u64) -> io::Result<Archive> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "invalid native snapshot");
    if !(HEADER..=MAX_ARCHIVE).contains(&len) {
        return Err(bad());
    }
    file.seek(SeekFrom::Start(0))?;
    let mut header = [0; HEADER as usize];
    file.read_exact(&mut header)?;
    let length = u64::from_le_bytes(header[8..16].try_into().expect("size field"));
    if &header[..8] != MAGIC || length != len - HEADER {
        return Err(bad());
    }
    let mut digest = Sha256::new();
    let mut chunk = [0; 16 * 1024];
    let mut remaining = length;
    while remaining > 0 {
        let n = (remaining as usize).min(chunk.len());
        file.read_exact(&mut chunk[..n])?;
        digest.update(&chunk[..n]);
        remaining -= n as u64;
    }
    if digest.finalize()[..] != header[16..] {
        return Err(bad());
    }
    file.seek(SeekFrom::Start(HEADER))?;
    serde_json::from_reader(BufReader::new(file.take(length))).map_err(io::Error::other)
}

fn decode_archive(name: &str, config: &Value, file: &mut File, len: u64) -> io::Result<Archive> {
    if !(MIN_RESTORE_BYTES..=MAX_ARCHIVE).contains(&len) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid archive length",
        ));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut lead = [0; 8];
    file.read_exact(&mut lead)?;
    if &lead == MAGIC {
        return decode(file, len);
    }
    let stream = crate::go_snapshot::read(config.clone(), file, len)?;
    Ok(Archive {
        name: name.into(),
        stream,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_length_and_digest_before_parse() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = Store::open(dir.path()).unwrap();
        let config = config::stream("T", &json!({"name":"T"})).unwrap();
        let image = Archive {
            name: "T".into(),
            stream: Stream::new(config, now()),
        };
        let (mut file, n) = encode(&image, &store).unwrap();
        assert_eq!(decode(&mut file, n).unwrap().stream, image.stream);
        for declared in [0, HEADER - 1, n - 1, n + 1, MAX_ARCHIVE + 1] {
            assert!(decode(&mut file, declared).is_err(), "length {declared}");
        }
        file.seek(SeekFrom::Start(16)).unwrap();
        let mut first = [0];
        file.read_exact(&mut first).unwrap();
        file.seek(SeekFrom::Start(16)).unwrap();
        file.write_all(&[first[0] ^ 1]).unwrap();
        assert!(decode(&mut file, n).is_err());
    }

    #[test]
    fn sequence_attachment_and_declared_limits_checked() {
        let values =
            |messages, first, last| json!({"messages":messages,"first_seq":first,"last_seq":last});
        for (n, first, last) in [(0, 0, 0), (0, 11, 10), (1, 10, 10), (2, 10, 99_999)] {
            assert!(Counts::from_request(&values(n, first, last)).is_some());
        }
        for (n, first, last) in [
            (0, 0, 1),
            (1, 0, 0),
            (0, 10, 10),
            (2, 10, 10),
            (1, 10, u64::MAX),
        ] {
            assert!(Counts::from_request(&values(n, first, last)).is_none());
        }
        let c = config::stream(
            "T",
            &json!({"name":"T", "subjects":["t.*"], "max_msgs_per_subject":1}),
        )
        .unwrap();
        let mut s = Stream::new(c, now());
        s.append("t.a", &[], b"a", now()).unwrap();
        assert!(valid_archive("T", &s));
        let valid = s.messages[&1].clone();
        s.messages.insert(2, valid.clone());
        s.seq = 2;
        assert!(!valid_archive("T", &s));
        s.messages.remove(&2);
        s.messages.get_mut(&1).unwrap().subject = "other.a".into();
        assert!(!valid_archive("T", &s));
        s.messages.insert(1, valid);
        assert!(valid_archive("T", &s));
    }
}
