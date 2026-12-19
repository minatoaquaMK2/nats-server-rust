// SPDX-License-Identifier: Apache-2.0
//! One unfiltered pull durable with a known, fully acknowledged prefix.
use super::{only_directory, Level, Reader};
use crate::{format, import::read_metadata, import::valid_name, Consumer, Error, Result};
use serde::Deserialize;
use std::path::Path;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    #[serde(rename = "Created")]
    created: String,
    #[serde(rename = "Name")]
    directory_name: String,
    name: String,
    durable_name: String,
    deliver_policy: String,
    ack_policy: String,
    ack_wait: u64,
    max_deliver: i64,
    replay_policy: String,
    max_waiting: u64,
    max_ack_pending: u64,
    num_replicas: u64,
    metadata: Level,
}

pub(super) fn read(
    reader: &mut Reader,
    obs: &Path,
    stream: &str,
    last: u64,
    name: &str,
    expected: u64,
) -> Result<Consumer> {
    valid_name(name)?;
    if expected == 0 || expected > last || only_directory(reader, obs)? != name {
        return Err(Error::Invalid("unexpected durable name or ACK floor"));
    }
    let path = obs.join(name);
    // All three are required. Never reset a missing or empty o.dat to zero.
    if reader.list(&path, 3)?.len() != 3 {
        return Err(Error::Invalid("incomplete durable checkpoint"));
    }
    let raw = read_metadata(reader, &path, format::key(&format!("{stream}/{name}")))?;
    if raw.first() != Some(&b'{') {
        return Err(Error::Invalid("expected consumer metadata object"));
    }
    let p: Profile = serde_json::from_slice(&raw)?;
    if p.directory_name != name
        || p.name != name
        || p.durable_name != name
        || p.deliver_policy != "all"
        || p.ack_policy != "explicit"
        || p.ack_wait != 30_000_000_000
        || p.max_deliver != -1
        || p.replay_policy != "instant"
        || p.max_waiting != 512
        || p.max_ack_pending != 1000
        || p.num_replicas != 0
        || !matches!(p.metadata,Level::Required(s) if s=="0")
        || !p.created.ends_with('Z')
        || !matches!(p.created.len(), 20 | 22..=30)
        || OffsetDateTime::parse(&p.created, &Rfc3339).is_err()
    {
        return Err(Error::Unsupported(
            "outside default explicit-ACK pull durable profile",
        ));
    }
    // v2 has no checksum. Require independently supplied progress and zero
    // pending/redelivered entries. 2 header bytes, 4 varints and 2 zero counts.
    let data = reader.read(&path.join("o.dat"), 44)?;
    let (ack_floor, delivered, pending, redelivered) = format::consumer(&data, 0, last)?;
    if ack_floor.consumer != expected || ack_floor.stream != expected || delivered != ack_floor {
        return Err(Error::Invalid(
            "consumer checkpoint disagrees with expected ACK floor",
        ));
    }
    Ok(Consumer {
        created: p.created,
        metadata: serde_json::from_slice(&raw)?,
        ack_floor,
        delivered,
        pending,
        redelivered,
    })
}
