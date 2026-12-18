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
/// The Unix replica host takes the exclusive lock on this same directory
/// *before* examining or creating its image. Hold a shared lock throughout
/// every standalone account's lifetime in addition to its own engine lock.
/// Either order of two first launches must have a single storage owner.
pub(crate) fn open_standalone(root: &Path) -> io::Result<Option<fs::File>> {
    #[cfg(unix)]
    let owner = {
        if !root.try_exists()? {
            fs::create_dir_all(root)?;
        } else if !root.is_dir() {
            return Err(incompatible(root));
        }
        let dir = fs::File::open(root)?;
        fs2::FileExt::try_lock_shared(&dir)?;
        Some(dir)
    };
    #[cfg(not(unix))]
    let owner = None; // the durable replica host requires Unix
    validate(root)?;
    Ok(owner)
}

pub fn validate(root: &Path) -> io::Result<()> {
    validate_common(root)?;
    // An enrolled disk belongs to the group even before its first image,
    // or if a damaged installation has since lost that image.
    for name in ["raft.full", ".nats-r3"] {
        match fs::symlink_metadata(root.join(name)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "refusing replicated JetStream store for a standalone engine",
                ))
            }
        }
    }
    Ok(())
}

#[cfg(feature = "replica-ingress")]
pub(crate) fn validate_replica(root: &Path) -> io::Result<()> {
    validate_common(root)?;
    if root.join("jetstream-rust").try_exists()? || root.join("jetstream-rust").is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "refusing standalone JetStream store for a replicated account",
        ));
    }
    Ok(())
}

fn validate_common(root: &Path) -> io::Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standalone_rejects_enrolled_store_before_first_raft_image() {
        let root = tempfile::tempdir().unwrap();
        let identity = root.path().join(".nats-r3");
        fs::create_dir(&identity).unwrap();
        let result = open_standalone(root.path());
        assert!(
            result.is_err(),
            "standalone acquired an enrolled disk without raft.full: {result:?}"
        );
        assert!(!root.path().join("jetstream-rust").exists());
        assert!(identity.is_dir());
    }

    #[test]
    fn dedicated_replica_store_cannot_start_an_empty_standalone_engine() {
        let root = tempfile::tempdir().unwrap();
        let image = root.path().join("raft.full");
        fs::write(&image, b"reserved").unwrap();
        let error = validate(root.path()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read(image).unwrap(), b"reserved");
        assert!(!root.path().join("jetstream-rust").exists());
    }

    #[cfg(feature = "replica-ingress")]
    #[test]
    fn routing_and_standalone_roots_are_disjoint() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("jetstream-rust")).unwrap();
        validate(root.path()).unwrap();
        assert!(validate_replica(root.path()).is_err());
        let other = tempfile::tempdir().unwrap();
        fs::create_dir(other.path().join("jetstream")).unwrap();
        fs::write(other.path().join("jetstream/meta"), b"untouched").unwrap();
        assert!(validate_replica(other.path()).is_err());
        assert!(validate(other.path()).is_err());
    }
}
