//! Reject upstream storage before opening a Rust engine, even if the first
//! account would otherwise be empty. There is no Go file-store reader yet.
use std::{fs, io, path::Path};
fn incompatible(dir: &Path) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData,format!(
        "refusing incompatible JetStream data at {}: the Rust snapshot format cannot read the upstream Go store; choose an empty -sd directory",
        dir.display()))
}
fn populated(path: &Path) -> io::Result<bool> {
    if !path.try_exists()? {
        return Ok(false);
    }
    if !path.is_dir() {
        return Ok(true);
    }
    Ok(fs::read_dir(path)?.next().transpose()?.is_some())
}
pub fn validate(root: &Path) -> io::Result<()> {
    if !root.try_exists()? {
        return Ok(());
    }
    if !root.is_dir() {
        return Err(incompatible(root));
    }
    // Upstream accepts a base or a path ending in the JetStream store name.
    for name in ["jetstream", "streams", "_meta_", "_js_"] {
        if populated(&root.join(name))? {
            return Err(incompatible(root));
        }
    }
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let p = entry.path();
        if entry.file_name() == "jetstream-rust" {
            if !entry.file_type()?.is_dir() {
                return Err(incompatible(&p));
            }
            for account in fs::read_dir(&p)? {
                let account = account?;
                if !account.file_type()?.is_dir() {
                    return Err(incompatible(&p));
                }
                let namespace = account.path().join("rust-jetstream-v1");
                if !namespace.is_dir() || namespace.is_symlink() {
                    return Err(incompatible(&p));
                }
            }
        } else if entry.file_type()?.is_dir() && populated(&p.join("streams"))? {
            return Err(incompatible(&p));
        }
    }
    Ok(())
}
