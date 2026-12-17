// SPDX-License-Identifier: Apache-2.0
//! Explicit immutable application checkpoint. Not a Raft log or voter store.
//! The caller supplies an existing private directory, unique per checkpoint,
//! plus a trusted node and applied position from outside that directory.
use super::{invalid, Frozen, Machine, Meta};
use openraft::{storage::RaftStateMachine, RaftSnapshotBuilder};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

const MAGIC: &[u8; 8] = b"NJSAPP01";
const NAME: &str = "replica.image";
const MAX_IMAGE: usize = 16 * 1024 * 1024;

fn digest(node: u64, body: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(MAGIC);
    h.update(node.to_be_bytes());
    h.update(body);
    h.finalize().into()
}

fn validate(node: u64, meta: &Meta) -> io::Result<()> {
    let Some(through) = meta.last_log_id.as_ref() else {
        return Err(invalid("snapshot lacks applied position"));
    };
    let Some(membership) = meta.last_membership.log_id() else {
        return Err(invalid("snapshot lacks membership position"));
    };
    if membership > through
        || membership.index() > through.index()
        || !meta.last_membership.voter_ids().any(|id| id == node)
    {
        return Err(invalid("expected a committed snapshot of this voter"));
    }
    Ok(())
}

/// Explicit checkpoint at an applied boundary, never on the ordinary ACK path.
/// The caller runs this on a maintenance task, not the broker dispatcher.
pub async fn save(machine: &mut Machine, dir: &Path, node: u64) -> io::Result<Meta> {
    let snap = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await?;
    validate(node, &snap.meta)?;
    let body = snap.snapshot;
    if body.len() > MAX_IMAGE {
        return Err(invalid("snapshot exceeds local checkpoint limit"));
    }
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.write_all(MAGIC)?;
    temp.write_all(&digest(node, &body))?;
    temp.write_all(&body)?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(dir.join(NAME))
        .map_err(|e| e.error)?;
    File::open(dir)?.sync_all()?;
    Ok(snap.meta)
}

/// Recover application state only, before starting a listener. The checksum
/// detects accidental damage, not forgery. This is NOT a safe node bootstrap:
/// votes, log continuity and durable node identity are the host's concern.
pub async fn load(dir: &Path, node: u64, expected: &Meta) -> io::Result<Machine> {
    validate(node, expected)?;
    let mut f = File::open(dir.join(NAME))?;
    let mut magic = [0; 8];
    let mut checksum = [0; 32];
    f.read_exact(&mut magic)?;
    f.read_exact(&mut checksum)?;
    let mut body = Vec::new();
    f.take(MAX_IMAGE as u64 + 1).read_to_end(&mut body)?;
    if &magic != MAGIC || body.len() > MAX_IMAGE || digest(node, &body) != checksum {
        return Err(invalid("incompatible or damaged local checkpoint"));
    }
    let mut machine = Machine::default();
    machine.install_snapshot(expected, body).await?;
    // Compare the installed (not merely cached) state with the exact bytes
    // from disk. Reject any unrecognized fields or lossy deserialization.
    {
        let live = machine.0.lock().await;
        let restored = Frozen {
            meta: Meta {
                last_log_id: live.applied.through.clone(),
                last_membership: live.applied.membership.clone(),
            },
            state: live.applied.replica.checkpoint()?,
        };
        let canonical = serde_json::to_vec(&restored).map_err(io::Error::other)?;
        if live.snapshot.as_ref().map(|s| &s.snapshot) != Some(&canonical) {
            return Err(invalid("noncanonical or lossy application checkpoint"));
        }
    }
    Ok(machine)
}
