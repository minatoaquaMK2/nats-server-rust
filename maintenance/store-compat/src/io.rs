// SPDX-License-Identifier: Apache-2.0
use crate::{Error, Result};
use std::fs::{self, File, Metadata};
use std::io::Read;
use std::path::{Path, PathBuf};

pub(crate) struct Reader {
    remaining: usize,
    require_single_link: bool,
    files: Vec<(PathBuf, Metadata)>,
    dirs: Vec<(PathBuf, Metadata)>,
}
impl Reader {
    pub fn new(byte_limit: usize) -> Self {
        Self {
            remaining: byte_limit,
            require_single_link: false,
            files: Vec::new(),
            dirs: Vec::new(),
        }
    }
    pub fn for_store(byte_limit: usize) -> Self {
        Self {
            require_single_link: true,
            ..Self::new(byte_limit)
        }
    }
    pub fn check_ancestors(&self, root: &Path) -> Result<()> {
        for p in root.ancestors().filter(|p| !p.as_os_str().is_empty()) {
            if !fs::symlink_metadata(p)?.is_dir() {
                return Err(Error::Invalid("source path must use real directories"));
            }
        }
        Ok(())
    }
    pub fn list(&mut self, dir: &Path, max: usize) -> Result<Vec<(String, bool)>> {
        let m = fs::symlink_metadata(dir)?;
        if !m.is_dir() {
            return Err(Error::Invalid("expected directory without symlink"));
        }
        let mut files = Vec::new();
        for entry in fs::read_dir(dir)? {
            if files.len() >= max {
                return Err(Error::Limit("directory entries"));
            }
            let entry = entry?;
            let ty = entry.file_type()?;
            if !(ty.is_file() || ty.is_dir()) {
                return Err(Error::Invalid("special file or symlink"));
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Error::Unsupported("non-UTF-8 filename"))?;
            files.push((name, ty.is_dir()));
        }
        self.dirs.push((dir.into(), m));
        files.sort_unstable();
        Ok(files)
    }
    pub fn read(&mut self, path: &Path, max: usize) -> Result<Vec<u8>> {
        let m = fs::symlink_metadata(path)?;
        if !m.is_file() {
            return Err(Error::Invalid("expected regular file without symlink"));
        }
        #[cfg(unix)]
        if self.require_single_link && std::os::unix::fs::MetadataExt::nlink(&m) != 1 {
            return Err(Error::Unsupported("hard-linked store file"));
        }
        let size = usize::try_from(m.len()).map_err(|_| Error::Limit("file size"))?;
        if size > max || size > self.remaining {
            return Err(Error::Limit("file or aggregate size"));
        }
        let f = open(path)?;
        if !identical(&m, &f.metadata()?) {
            return Err(Error::Invalid("source file changed before read"));
        }
        let mut bytes = Vec::with_capacity(size);
        (&f).take(size as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() != size || !identical(&m, &f.metadata()?) {
            return Err(Error::Invalid("source file changed during read"));
        }
        self.remaining -= size;
        self.files.push((path.into(), m));
        Ok(bytes)
    }
    pub fn finish(self) -> Result<()> {
        for (p, m) in self.files.into_iter().chain(self.dirs) {
            if !identical(&m, &fs::symlink_metadata(p)?) {
                return Err(Error::Invalid("source changed while snapshot was read"));
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
fn open(path: &Path) -> Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    Ok(fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?)
}
#[cfg(not(unix))]
fn open(_: &Path) -> Result<File> {
    Err(Error::Unsupported(
        "read-only import currently requires Unix",
    ))
}

#[cfg(unix)]
fn identical(a: &Metadata, b: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.dev() == b.dev()
        && a.ino() == b.ino()
        && a.mode() == b.mode()
        && a.size() == b.size()
        && a.mtime() == b.mtime()
        && a.mtime_nsec() == b.mtime_nsec()
        && a.ctime() == b.ctime()
        && a.ctime_nsec() == b.ctime_nsec()
}
#[cfg(not(unix))]
fn identical(_: &Metadata, _: &Metadata) -> bool {
    false
}
