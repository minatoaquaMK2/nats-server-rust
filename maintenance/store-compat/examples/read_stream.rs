// SPDX-License-Identifier: Apache-2.0
//! Evidence for tools/read_stream.py. Print digests, never the raw payloads.
use nats_store_compat::ReadOnlyFileStore;
use serde_json::json;
use sha2::{Digest, Sha256};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::args_os().nth(1).ok_or("expected Go -sd root")?;
    let store = ReadOnlyFileStore::open(root)?;
    let state = store.state();
    let mut messages = Vec::new();
    for item in store.messages() {
        let m = store.get(item.sequence).ok_or("missing live sequence")?;
        messages.push(json!({
            "seq": m.sequence,
            "subject": m.subject,
            "time_ns": m.timestamp_nanoseconds,
            "headers": format!("{:x}", Sha256::digest(&m.headers)),
            "body": format!("{:x}", Sha256::digest(&m.payload)),
            "size": m.payload.len(),
        }));
    }
    let result = json!({"name": store.name(), "state": state, "messages": messages});
    serde_json::to_writer(std::io::stdout().lock(), &result)?;
    Ok(())
}
