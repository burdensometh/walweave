use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use walweave::{validate_key, Error, Result, MAX_KEY_BYTES, MAX_VALUE_BYTES};

use super::super::protocol::{append_hex, decode_hex};
use super::wire::Session;

fn parent(path: &Path) -> &Path {
    path.parent().filter(|dir| !dir.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."))
}

pub(super) fn key(text: &str) -> Result<Vec<u8>> {
    let key = decode_hex(text, MAX_KEY_BYTES)?;
    validate_key(&key)?;
    Ok(key)
}

pub(super) fn read_value(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let file = File::open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(Error::invalid(format!("{} is not a regular file", path.display())));
    }
    if metadata.len() > limit as u64 {
        return Err(Error::limit(format!("{} exceeds remaining value budget", path.display())));
    }
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(Error::limit(format!("{} grew past value budget", path.display())));
    }
    Ok(bytes)
}

pub(super) fn append_value(line: &mut String, bytes: &[u8]) {
    if bytes.is_empty() {
        line.push('_');
    } else {
        append_hex(line, bytes);
    }
}

pub(super) fn put(session: &mut Session, key_text: &str, path: &Path) -> Result<()> {
    let key = key(key_text)?;
    let data = read_value(path, MAX_VALUE_BYTES)?;
    let mut command = String::with_capacity(5 + 2 * (key.len() + data.len()));
    command.push_str("PUT ");
    append_hex(&mut command, &key);
    command.push(' ');
    append_value(&mut command, &data);
    let reply = session.exchange(&command)?;
    reply.check()?;
    println!("{}", reply.line);
    Ok(())
}

pub(super) fn get(
    session: &mut Session,
    key_text: &str,
    view: &str,
    path: &Path,
    replace: bool,
) -> Result<()> {
    let key = key(key_text)?;
    if view != "latest"
        && view.parse::<u64>().is_err()
        && !walweave::snapshot::validate_name(view.as_bytes()).is_ok()
    {
        return Err(Error::invalid("view must be latest, a snapshot token, or a saved read point name"));
    }
    let mut command = String::from("GET ");
    append_hex(&mut command, &key);
    command.push(' ');
    command.push_str(view);
    let reply = session.exchange(&command)?;
    reply.check()?;
    let mut parts = reply.line.split_ascii_whitespace();
    if parts.next() != Some("OK") {
        return Err(Error::corrupt("invalid GET reply"));
    }
    match parts.next() {
        Some("ABSENT") => return Err(Error::Missing("key is absent".into())),
        Some("DELETED") => return Err(Error::Missing("key was deleted".into())),
        Some("VALUE") => {}
        _ => return Err(Error::corrupt("unknown GET reply")),
    }
    let version = parts
        .next()
        .and_then(|text| text.parse::<u64>().ok())
        .filter(|version| *version > 0)
        .ok_or_else(|| Error::corrupt("GET reply has invalid version"))?;
    let hex = parts.next().ok_or_else(|| Error::corrupt("GET reply has no value bytes"))?;
    if parts.next().is_some() {
        return Err(Error::corrupt("GET reply has trailing fields"));
    }
    let bytes = decode_hex(hex, MAX_VALUE_BYTES)?;
    materialize(path, &bytes, replace)?;
    println!("OK FILE version={version} bytes={}", bytes.len());
    Ok(())
}

struct PendingExport {
    path: PathBuf,
}

impl PendingExport {
    fn create(target: &Path) -> Result<(Self, File)> {
        static SERIAL: AtomicU64 = AtomicU64::new(1);
        let leaf = target.file_name().ok_or_else(|| Error::invalid("output needs a file name"))?;
        for _ in 0..16 {
            let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
            let mut name = OsString::from(".");
            name.push(leaf);
            name.push(format!(".walweave-{}-{serial}", std::process::id()));
            let path = parent(target).join(name);
            match OpenOptions::new().write(true).create_new(true).mode(0o600).open(&path) {
                Ok(file) => return Ok((Self { path }, file)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(Error::Busy("unable to allocate download temporary file".into()))
    }
}

impl Drop for PendingExport {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn materialize(path: &Path, bytes: &[u8], replace: bool) -> Result<()> {
    let (temporary, mut file) = PendingExport::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    if replace {
        fs::rename(&temporary.path, path)?;
    } else {
        fs::hard_link(&temporary.path, path).map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                Error::Conflict(format!("output {} already exists", path.display()))
            } else {
                error.into()
            }
        })?;
        fs::remove_file(&temporary.path)?;
    }
    File::open(parent(path))?.sync_all()?;
    Ok(())
}
