use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};

use crate::codec::sync_dir;
use crate::{Error, Result};

pub(super) fn parent_of(path: &Path) -> &Path {
    path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."))
}

fn pending_path(destination: &Path, tag: &str) -> Result<PathBuf> {
    static SERIAL: AtomicU64 = AtomicU64::new(1);
    let name = destination.file_name().ok_or_else(|| Error::invalid("destination needs a file name"))?;
    let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
    let mut temporary = OsString::from(".");
    temporary.push(name);
    temporary.push(format!(".{tag}-{}-{serial}", std::process::id()));
    Ok(destination.with_file_name(temporary))
}

fn require_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(Error::Conflict(format!("destination {} already exists", path.display()))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) struct ArchiveOutput {
    target: PathBuf,
    pending: PathBuf,
}

impl ArchiveOutput {
    pub(super) fn new(target: &Path) -> Result<(Self, File)> {
        require_absent(target)?;
        let pending = pending_path(target, "backup")?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let file = options.open(&pending)?;
        Ok((Self { target: target.to_owned(), pending }, file))
    }

    pub(super) fn publish(self) -> Result<()> {
        fs::hard_link(&self.pending, &self.target)?;
        fs::remove_file(&self.pending)?;
        sync_dir(parent_of(&self.target))
    }
}

impl Drop for ArchiveOutput {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.pending);
    }
}

pub(super) struct RestoreDirectory {
    target: PathBuf,
    pending: PathBuf,
    renamed: bool,
    _lease: File,
}

impl RestoreDirectory {
    pub(super) fn new(target: &Path) -> Result<Self> {
        let parent = fs::canonicalize(parent_of(target))?;
        let name = target.file_name().ok_or_else(|| Error::invalid("restore needs a directory name"))?;
        let target = parent.join(name);
        let mut lock = OsString::from(".");
        lock.push(name);
        lock.push(".restore.lock");
        let lease = OpenOptions::new()
            .write(true)
            .read(true)
            .create(true)
            .truncate(false)
            .open(parent.join(lock))?;
        lease.try_lock().map_err(|error| Error::Busy(format!("restore destination is locked: {error}")))?;
        require_absent(&target)?;

        let pending = pending_path(&target, "restore")?;
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        directory.mode(0o700);
        directory.create(&pending)?;
        Ok(Self { target, pending, renamed: false, _lease: lease })
    }

    pub(super) fn path(&self) -> &Path {
        &self.pending
    }

    pub(super) fn publish(mut self) -> Result<()> {
        require_absent(&self.target)?;
        fs::rename(&self.pending, &self.target)?;
        self.renamed = true;
        sync_dir(parent_of(&self.target))
    }
}

impl Drop for RestoreDirectory {
    fn drop(&mut self) {
        if !self.renamed {
            let _ = fs::remove_dir_all(&self.pending);
        }
    }
}
