use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};

use walweave::{Error, Result};

pub(super) struct Endpoint {
    path: PathBuf,
    device: u64,
    inode: u64,
    listener: UnixListener,
    _lease: File,
}

fn lock_path(path: &Path) -> Result<PathBuf> {
    let name = path.file_name().ok_or_else(|| Error::invalid("socket path needs a file name"))?;
    let mut lock = OsString::from(name);
    lock.push(".lock");
    Ok(path.with_file_name(lock))
}

fn clear_stale(path: &Path) -> Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if !metadata.file_type().is_socket() {
        return Err(Error::Conflict(format!("socket path {} is occupied", path.display())));
    }
    match UnixStream::connect(path) {
        Ok(_) => Err(Error::Busy(format!("socket {} is already listening", path.display()))),
        Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
            let current = fs::symlink_metadata(path)?;
            if current.dev() != metadata.dev() || current.ino() != metadata.ino() {
                return Err(Error::Conflict("socket changed during stale cleanup".into()));
            }
            fs::remove_file(path)?;
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

impl Endpoint {
    pub(super) fn bind(path: &Path) -> Result<Self> {
        let lease = OpenOptions::new()
            .create(true)
            .truncate(false)
            .mode(0o600)
            .read(true)
            .write(true)
            .open(lock_path(path)?)?;
        lease.try_lock().map_err(|error| Error::Busy(format!("socket path lock: {error}")))?;
        clear_stale(path)?;
        let listener = UnixListener::bind(path)?;
        let metadata = fs::symlink_metadata(path)?;
        let bound = Self {
            path: path.to_owned(),
            device: metadata.dev(),
            inode: metadata.ino(),
            listener,
            _lease: lease,
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        Ok(bound)
    }

    pub(super) fn accept(&self) -> Result<UnixStream> {
        loop {
            match self.listener.accept() {
                Ok((stream, _)) => return Ok(stream),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Ok(metadata) = fs::symlink_metadata(&self.path) {
            if metadata.dev() == self.device && metadata.ino() == self.inode && metadata.file_type().is_socket() {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}
