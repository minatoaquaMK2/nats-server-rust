// SPDX-License-Identifier: Apache-2.0
#![forbid(unsafe_code)]
//! An offline-only command. It builds a complete new store; it never teaches
//! the server to open foreign data on startup.

mod image;

use fs2::FileExt;
use image::{Image, NATIVE_FORMAT};
use nats_rust_jetstream::{handoff, Engine};
use nats_store_compat::{
    export_go_stream, import_stream_with_limits, ImportedStream, Limits, ReadOnlyFileStore,
};
use rustix::fs::{renameat_with, RenameFlags, CWD};
use serde_json::Value;
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MAX_STREAMS: usize = 32;
const MAX_STATE_BYTES: usize = 64 * 1024 * 1024;
const MAX_ACCOUNT_LIVE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_ACCOUNT_MESSAGES: usize = 200_000;
const MAX_GO_INPUT_BYTES: u64 = 128 * 1024 * 1024;
const MAX_COMPONENT_FILES: usize = 32_768;
const NATIVE_NS: &str = "rust-jetstream-v1";
const NATIVE_FILE: &str = "state.json";

fn bad(detail: &str) -> Box<dyn std::error::Error> {
    io::Error::new(io::ErrorKind::InvalidData, detail.to_owned()).into()
}
pub(crate) fn unix_ns() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
    )?)
}
fn children(path: &Path, max: usize) -> Result<Vec<(String, bool)>> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(bad("input must be a real directory"));
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(path)? {
        if out.len() >= max {
            return Err(bad("source directory entry limit"));
        }
        let e = entry?;
        let ty = e.file_type()?;
        if !ty.is_dir() && !ty.is_file() {
            return Err(bad("source contains a symlink or other special file"));
        }
        out.push((
            e.file_name()
                .into_string()
                .map_err(|_| bad("non-UTF-8 source name"))?,
            ty.is_dir(),
        ));
    }
    out.sort_unstable();
    Ok(out)
}
fn check_ancestors(path: &Path) -> Result<()> {
    for d in path.ancestors().filter(|d| !d.as_os_str().is_empty()) {
        if !fs::symlink_metadata(d)?.is_dir() {
            return Err(bad(
                "source or target contains a symlink or nondirectory ancestor",
            ));
        }
    }
    Ok(())
}
fn real_file(path: &Path) -> Result<(File, Metadata)> {
    let expected = fs::symlink_metadata(path)?;
    if !expected.is_file() {
        return Err(bad("expected a real regular file"));
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !same(&expected, &file.metadata()?) {
        return Err(bad("source file changed while opening"));
    }
    Ok((file, expected))
}
fn same(a: &Metadata, b: &Metadata) -> bool {
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.mode() == b.mode()
        && a.size() == b.size()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
}
fn read_image(path: &Path) -> Result<Image> {
    let (f, before) = real_file(path)?;
    if before.len() > MAX_STATE_BYTES as u64 {
        return Err(bad("native snapshot byte limit"));
    }
    let mut data = Vec::with_capacity(before.len() as usize);
    (&f).take(before.len() + 1).read_to_end(&mut data)?;
    if data.len() as u64 != before.len()
        || !same(&before, &f.metadata()?)
        || !same(&before, &fs::symlink_metadata(path)?)
    {
        return Err(bad("native source snapshot changed during read"));
    }
    let i: Image = serde_json::from_slice(&data)?;
    i.valid_format()?;
    Ok(i)
}
// Per-account, not per-stream. Charge even bytes of logically deleted
// records so a collection of clean but huge block files remains bounded.
fn footprint(path: &Path, depth: usize, left: &mut u64, files: &mut usize) -> Result<u64> {
    if depth > 3 {
        return Err(bad("source Go streams layout is too deep"));
    }
    let before = *left;
    for (entry, is_dir) in children(path, (*files).min(8192))? {
        if *files == 0 {
            return Err(bad("account source file-count limit"));
        }
        *files -= 1;
        let next = path.join(entry);
        if is_dir {
            footprint(&next, depth + 1, left, files)?;
        } else {
            let meta = fs::symlink_metadata(next)?;
            if !meta.is_file() {
                return Err(bad("source entry changed during budget check"));
            }
            *left = left
                .checked_sub(meta.len())
                .ok_or_else(|| bad("Go source account file-byte limit"))?;
        }
    }
    Ok(before - *left)
}

fn read_go(path: &Path) -> Result<Vec<ImportedStream>> {
    check_ancestors(path)?;
    if path.file_name().and_then(|n| n.to_str()) != Some("streams")
        || path
            .parent()
            .and_then(Path::file_name)
            .and_then(|n| n.to_str())
            != Some("$G")
    {
        return Err(bad(
            "pass the default $G account's stopped Go streams directory",
        ));
    }
    let before = fs::symlink_metadata(path)?;
    let mut data = Vec::new();
    let mut accounted_bytes = 0u64;
    let mut accounted_records = 0usize;
    let mut disk_left = MAX_GO_INPUT_BYTES;
    let mut files_left = MAX_COMPONENT_FILES;
    for (name, is_dir) in children(path, MAX_STREAMS)? {
        if !is_dir {
            return Err(bad("non-directory in Go account stream list"));
        }
        let dir = path.join(name);
        let observed = footprint(&dir, 0, &mut disk_left, &mut files_left)?;
        let stream = import_stream_with_limits(
            dir,
            Limits {
                max_input_bytes: observed as usize,
                max_records: MAX_ACCOUNT_MESSAGES,
                max_consumers: 512,
                ..Limits::default()
            },
        )?;
        accounted_bytes = accounted_bytes
            .checked_add(stream.state.live_bytes)
            .ok_or_else(|| bad("account byte limit"))?;
        accounted_records = accounted_records
            .checked_add(stream.messages.len())
            .ok_or_else(|| bad("account record limit"))?;
        if accounted_bytes > MAX_ACCOUNT_LIVE_BYTES || accounted_records > MAX_ACCOUNT_MESSAGES {
            return Err(bad(
                "Go account exceeds migration byte or message count bounds",
            ));
        }
        data.push(stream);
    }
    if !same(&before, &fs::symlink_metadata(path)?) {
        return Err(bad("Go source layout changed while reading"));
    }
    if data.is_empty() {
        return Err(bad("no Go streams to migrate"));
    }
    Ok(data)
}
fn native_locked(path: &Path) -> Result<(File, Image)> {
    check_ancestors(path)?;
    if children(path, 6)? != [("jetstream-rust".to_owned(), true)]
        || children(&path.join("jetstream-rust"), 6)? != [("$G".to_owned(), true)]
        || children(&path.join("jetstream-rust/$G"), 6)? != [(NATIVE_NS.to_owned(), true)]
    {
        return Err(bad(
            "only a default-account isolated native Rust store is supported",
        ));
    }
    let ns = path.join("jetstream-rust/$G").join(NATIVE_NS);
    if children(&ns, 6)? != [("LOCK".into(), false), (NATIVE_FILE.into(), false)] {
        return Err(bad(
            "expected committed native snapshot without staged artifacts",
        ));
    }
    let (lock, _) = real_file(&ns.join("LOCK"))?;
    FileExt::try_lock_shared(&lock).map_err(|e| {
        if e.kind() == io::ErrorKind::WouldBlock {
            bad("native store is live; stop it and pass a quiescent copy")
        } else {
            Box::<dyn std::error::Error>::from(e)
        }
    })?;
    let image = read_image(&ns.join(NATIVE_FILE))?;
    if image.state.streams.is_empty() {
        return Err(bad("no native streams to migrate"));
    }
    Ok((lock, image))
}
fn mkdir(path: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    Ok(())
}
fn sync_tree(path: &Path) -> Result<()> {
    for e in fs::read_dir(path)? {
        let e = e?;
        if e.file_type()?.is_dir() {
            sync_tree(&e.path())?;
        } else {
            File::open(e.path())?.sync_all()?;
        }
    }
    File::open(path)?.sync_all()?;
    Ok(())
}
fn stage<T>(dest: &Path, build: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
    let b = dest
        .file_name()
        .ok_or_else(|| bad("new destination must have a name"))?;
    let p = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    check_ancestors(p)?;
    match fs::symlink_metadata(dest) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
        Ok(_) => return Err(bad("destination already exists")),
    }
    let pd = File::open(p)?;
    let tmp = tempfile::Builder::new()
        .prefix(".nats-native-migrate-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(p)?;
    let tree = tmp.path().join("store");
    mkdir(&tree)?;
    let result = build(&tree)?;
    sync_tree(&tree)?;
    #[cfg(test)]
    tests::publication_exit(83);
    renameat_with(CWD, &tree, &pd, b, RenameFlags::NOREPLACE).map_err(io::Error::from)?;
    pd.sync_all().map_err(|e| {
        io::Error::new(e.kind(),format!("destination already published but parent sync failed, inspect offline before use: {e}"))
    })?;
    #[cfg(test)]
    tests::publication_exit(84);
    Ok(result)
}
fn control(engine: &mut Engine, subject: &str, payload: &Value) -> Result<()> {
    let hello = engine.publish(
        subject,
        Some("_INBOX.migration"),
        &[],
        &serde_json::to_vec(payload)?,
    );
    if !hello.handled || hello.messages.len() != 1 {
        return Err(bad(
            "native engine did not accept staged configuration request",
        ));
    }
    let response: Value = serde_json::from_slice(&hello.messages[0].payload)?;
    if let Some(err) = response.get("error") {
        return Err(bad(&format!(
            "native engine rejected staged config: {}",
            err.get("description")
                .and_then(Value::as_str)
                .unwrap_or("configuration error")
        )));
    }
    Ok(())
}
fn save_image(path: &Path, image: &Image) -> Result<()> {
    let tmp = path.with_extension("migration-new");
    let f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&tmp)?;
    let mut writer = BufWriter::new(f);
    serde_json::to_writer(&mut writer, image)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    fs::rename(tmp, path)?;
    Ok(())
}
fn go_to_native(source: &Path, dest: &Path) -> Result<()> {
    let go = read_go(source)?;
    stage(dest, |tree| {
        let native_image = build_image(tree, go)?;
        let account = tree.join("jetstream-rust/$G");
        let native = account.join(NATIVE_NS).join(NATIVE_FILE);
        save_image(&native, &native_image)?;
        // Native storage validator confirms the newly populated image
        // under the actual code path. This never opens the source.
        drop(Engine::open(account)?);
        Ok(())
    })
}
fn build_image(tree: &Path, go: Vec<ImportedStream>) -> Result<Image> {
    let account = tree.join("jetstream-rust/$G");
    let native = account.join(NATIVE_NS).join(NATIVE_FILE);
    {
        // Generate canonical configs using the same engine the recipient
        // service links. This Engine only sees our writable staging copy.
        let mut engine = Engine::open(&account)?;
        for s in &go {
            control(
                &mut engine,
                &format!("$JS.API.STREAM.CREATE.{}", s.name),
                &image::stream_config(s)?,
            )?;
            for (name, c) in &s.consumers {
                control(
                    &mut engine,
                    &format!("$JS.API.CONSUMER.DURABLE.CREATE.{}.{name}", s.name),
                    &serde_json::json!({"stream_name":s.name,"config":image::consumer_config(name,c)?}),
                )?;
            }
        }
    }
    let mut native_image = read_image(&native)?;
    if native_image.format != NATIVE_FORMAT || native_image.state.streams.len() != go.len() {
        return Err(bad("incomplete staged native config"));
    }
    for s in go {
        let stage = native_image
            .state
            .streams
            .get_mut(&s.name)
            .ok_or_else(|| bad("staged stream missing"))?;
        image::apply(s, stage)?;
    }

    Ok(native_image)
}

fn read_bound(source: &Path, expected: Option<(&str, u64)>) -> Result<ImportedStream> {
    let limits = Limits {
        max_input_bytes: MAX_GO_INPUT_BYTES as usize,
        max_records: MAX_ACCOUNT_MESSAGES,
        max_consumers: usize::from(expected.is_some()),
        ..Limits::default()
    };
    let stream = match expected {
        Some((name, floor)) => ReadOnlyFileStore::open_acknowledged(source, limits, name, floor)?,
        None => ReadOnlyFileStore::open_with_limits(source, limits)?,
    }
    .into_stream();
    check_handoff_profile(&stream)?;
    Ok(stream)
}

fn handoff_copy(source: &Path, dest: &Path, expected: Option<(&str, u64)>) -> Result<handoff::Id> {
    let stream = read_bound(source, expected)?;
    stage(dest, |tree| {
        // Generate canonical configs on a private sibling of the new store.
        // Never use the source, or even a TMPDIR that could point inside it.
        let scratch = tree.with_file_name("canonical");
        mkdir(&scratch)?;
        let image = build_image(&scratch, vec![stream])?;
        Ok(handoff::create_staged(tree, &serde_json::to_vec(&image)?)?)
    })
}

fn check_handoff_profile(stream: &ImportedStream) -> Result<()> {
    // Do not reconstruct dedup state from incomplete history. In particular,
    // a valid Go index with deleted records can be inspected but not adopted.
    if stream.state.first_sequence != 1
        || stream.state.last_sequence != stream.messages.len() as u64
        || stream.messages.is_empty()
        || !stream.state.deleted_ranges.is_empty()
        || stream.state.physical_tombstones != 0
        || stream.state.physical_erased_records != 0
    {
        return Err(bad("handoff requires an intact sequence starting at one"));
    }
    if stream.consumers.len() > 1
        || stream.consumers.values().any(|c| {
            c.ack_floor != c.delivered
                || c.delivered.consumer != c.delivered.stream
                || !c.pending.is_empty()
                || !c.redelivered.is_empty()
        })
    {
        return Err(bad(
            "handoff requires at most one fully acknowledged consumer prefix",
        ));
    }
    Ok(())
}

fn handback(source: &Path, dest: &Path, id: handoff::Id) -> Result<()> {
    // Keep the exclusive lease until the parent directory has been synced.
    let lease = handoff::locked_image(source, id)?;
    let image: Image = serde_json::from_slice(lease.bytes())?;
    image.valid_format()?;
    if image.state.streams.len() != 1 {
        return Err(bad("handback requires one stream"));
    }
    stage(dest, |tree| {
        let (name, native) = image.state.streams.into_iter().next().unwrap();
        let stream = image::to_go(&name, native)?;
        check_handoff_profile(&stream)?;
        let out = tree.join("jetstream/$G/streams");
        fs::create_dir_all(&out)?;
        export_go_stream(&stream, out.join(&name))?;
        // A native client could have changed the configuration after import.
        // Apply the same strict read boundary before publishing the Go copy.
        let expected = stream
            .consumers
            .iter()
            .next()
            .map(|(name, c)| (name.as_str(), c.ack_floor.stream));
        if read_bound(tree, expected)? != stream {
            return Err(bad("handback checkpoint differs from the committed state"));
        }
        Ok(())
    })
}

fn native_to_go(source: &Path, dest: &Path) -> Result<()> {
    let (_source_lock, native) = native_locked(source)?;
    stage(dest, |tree| {
        // Validate on a private sibling within the destination staging area.
        let account = tree.with_file_name("validation");
        mkdir(&account)?;
        mkdir(&account.join(NATIVE_NS))?;
        save_image(&account.join(NATIVE_NS).join(NATIVE_FILE), &native)?;
        drop(Engine::open(account)?);
        export_native(native, tree)
    })
}

fn export_native(native: Image, tree: &Path) -> Result<()> {
    let mut go = Vec::new();
    let mut accounted_bytes = 0u64;
    let mut accounted_records = 0usize;
    for (name, s) in native.state.streams {
        let s = image::to_go(&name, s)?;
        accounted_bytes += s.state.live_bytes;
        accounted_records += s.messages.len();
        if accounted_bytes > MAX_ACCOUNT_LIVE_BYTES || accounted_records > MAX_ACCOUNT_MESSAGES {
            return Err(bad(
                "native account exceeds migration byte or message count bounds",
            ));
        }
        go.push(s);
    }
    let out = tree.join("jetstream/$G/streams");
    fs::create_dir_all(&out)?;
    for s in go {
        export_go_stream(&s, out.join(&s.name))?;
    }
    Ok(())
}

fn run() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [direction, attestation, flags @ .., source, destination] = args.as_slice() else {
        return Err(bad("usage: nats-native-store-bridge {handoff|handback|go-to-native|native-to-go} --stopped-copy [options] SOURCE NEW_DESTINATION"));
    };
    if attestation != "--stopped-copy" {
        return Err(bad(
            "stop the source service and pass a quiescent copy with --stopped-copy",
        ));
    }
    let s = PathBuf::from(source);
    let d = PathBuf::from(destination);
    // Even a new subtree inside the source would be a source write.
    let input = s.canonicalize()?;
    check_ancestors(&s)?;
    let parent = d
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let output_parent = parent.canonicalize()?;
    let direction = direction.to_str();
    // Do not even add files inside the larger backing store of an
    // explicitly named Go streams directory.
    let origin = if direction == Some("go-to-native") {
        let account_store = input.parent().and_then(Path::parent).unwrap_or(&input);
        if account_store.file_name().and_then(|v| v.to_str()) == Some("jetstream") {
            account_store.parent().unwrap_or(account_store)
        } else {
            account_store
        }
    } else {
        &input
    };
    if output_parent.starts_with(origin) {
        return Err(bad("destination must be outside the source tree"));
    }
    match (direction, flags) {
        (Some("handoff"), options) => {
            let expected = match options {
                [] => None,
                [key, name, seq, floor] if key == "--durable" && seq == "--ack-floor" => {
                    let name = name.to_str().ok_or_else(|| bad("expected durable name"))?;
                    let floor = floor.to_str().ok_or_else(|| bad("expected ACK floor"))?;
                    let n = floor.parse::<u64>()?;
                    if n == 0 || n.to_string() != floor {
                        return Err(bad("expected a positive decimal ACK floor"));
                    }
                    Some((name, n))
                }
                _ => {
                    return Err(bad(
                        "expected --durable NAME --ack-floor SEQUENCE or no consumer flags",
                    ))
                }
            };
            let id = handoff_copy(&s, &d, expected)?;
            println!("{id}");
            Ok(())
        }
        (Some("handback"), [option, value]) if option == "--handoff-id" => {
            let id = value
                .to_str()
                .ok_or_else(|| bad("expected handoff ID"))?
                .parse()?;
            handback(&s, &d, id)
        }
        (Some("go-to-native"), []) => go_to_native(&s, &d),
        (Some("native-to-go"), []) => native_to_go(&s, &d),
        _ => Err(bad(
            "unknown direction or invalid offline migration options",
        )),
    }
}
fn main() {
    if let Err(e) = run() {
        eprintln!("offline migration rejected: {e}");
        std::process::exit(1)
    }
}

#[cfg(test)]
mod tests;
