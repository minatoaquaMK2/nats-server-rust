// SPDX-License-Identifier: Apache-2.0
//! Explicit, offline installation for a new private Linux test deployment.
#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    let mut paths = std::env::args_os().skip(1);
    let path = paths
        .next()
        .filter(|_| paths.next().is_none())
        .ok_or_else(|| {
            std::io::Error::other("usage: provision /absolute/path/to/empty-0700-directory")
        })?;
    nats_local_owner_catalog::OwnerCatalog::provision(std::path::Path::new(&path))?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("owner-local provisioning requires Linux");
    std::process::exit(1)
}
