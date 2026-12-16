// SPDX-License-Identifier: Apache-2.0
use std::io::{self, Write};
use std::path::PathBuf;

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let Some(path) = args.next().map(PathBuf::from) else {
        return Err(
            "usage: nats-store-compat STREAM_DIRECTORY | --export SNAPSHOT NEW_STREAM_DIRECTORY"
                .into(),
        );
    };
    #[cfg(target_os = "linux")]
    if path == std::path::Path::new("--export") {
        let input = args
            .next()
            .map(PathBuf::from)
            .ok_or("expected normalized snapshot input")?;
        let output = args
            .next()
            .map(PathBuf::from)
            .ok_or("expected new stream directory")?;
        if args.next().is_some() {
            return Err("too many export arguments".into());
        }
        nats_store_compat::export_snapshot_file(input, output)?;
        return Ok(());
    }
    if args.next().is_some() {
        return Err("expected exactly one stream directory".into());
    }
    // Validate the entire snapshot before producing any output.
    let snapshot = nats_store_compat::import_stream(path)?;
    let mut out = io::BufWriter::new(io::stdout().lock());
    serde_json::to_writer(&mut out, &snapshot)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}
fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
