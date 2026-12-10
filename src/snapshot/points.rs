use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use crate::codec::{open_new, require_frame, sync_dir, write_frame, Decoder, Encoder};
use crate::{Error, Result};

use super::{validate_name, MAX_NAME_BYTES, MAX_SNAPSHOTS};

const POINTS_FILE: &str = "points.wp";
const STAGING_FILE: &str = "points.pending";
const POINTS_MAGIC: [u8; 4] = *b"WWPT";
const MAX_POINTS: usize = 4 + MAX_SNAPSHOTS * (4 + MAX_NAME_BYTES + 8);

/// Durable catalogue of named read points. Each entry stores a name and the
/// sequence that must stay readable for the life of the name.
pub(crate) struct Points {
    root: PathBuf,
}

impl Points {
    pub(crate) fn open(root: &Path) -> Result<(Self, Vec<(Vec<u8>, u64)>)> {
        let staging = root.join(STAGING_FILE);
        match fs::remove_file(&staging) {
            Ok(()) => sync_dir(root)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let entries = match File::open(root.join(POINTS_FILE)) {
            Ok(mut file) => {
                let len = file.metadata()?.len();
                let frame = require_frame(&mut file, POINTS_MAGIC, 0, len, MAX_POINTS, "read points")?;
                if frame.end != len {
                    return Err(Error::corrupt("read points file has trailing bytes"));
                }
                decode(&frame.bytes)?
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        Ok((Self { root: root.to_owned() }, entries))
    }

    /// Persist the complete set of names with a durable rename. On return the
    /// file reflects exactly the passed entries.
    pub(crate) fn persist(&self, entries: &[(Vec<u8>, u64)]) -> Result<()> {
        let bytes = encode(entries)?;
        let staging = self.root.join(STAGING_FILE);
        match fs::remove_file(&staging) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = open_new(&staging)?;
        write_frame(&mut file, POINTS_MAGIC, &bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&staging, self.root.join(POINTS_FILE))?;
        sync_dir(&self.root)
    }
}

fn encode(entries: &[(Vec<u8>, u64)]) -> Result<Vec<u8>> {
    if entries.len() > MAX_SNAPSHOTS {
        return Err(Error::limit("snapshot limit reached"));
    }
    let mut sorted = entries.to_vec();
    sorted.sort_by(|left, right| left.0.cmp(&right.0));
    let mut previous: Option<Vec<u8>> = None;
    let mut data = Encoder::new(4 + sorted.len() * (4 + MAX_NAME_BYTES + 8));
    data.u32(sorted.len() as u32);
    for (name, sequence) in &sorted {
        validate_name(name)?;
        if previous.as_deref() == Some(name.as_slice()) {
            return Err(Error::corrupt("duplicate saved read point name"));
        }
        data.sized(name)?;
        data.u64(*sequence);
        previous = Some(name.clone());
    }
    Ok(data.finish())
}

fn decode(bytes: &[u8]) -> Result<Vec<(Vec<u8>, u64)>> {
    let mut data = Decoder::new(bytes, "read points");
    let count = data.u32()? as usize;
    if count > MAX_SNAPSHOTS {
        return Err(Error::corrupt("read points file declares too many entries"));
    }
    let mut entries = Vec::with_capacity(count);
    let mut previous: Option<Vec<u8>> = None;
    for _ in 0..count {
        let name = data.sized(MAX_NAME_BYTES)?.to_vec();
        validate_name(&name)?;
        if previous.as_deref().is_some_and(|last| last >= name.as_slice()) {
            return Err(Error::corrupt("read points are not strictly ordered"));
        }
        let sequence = data.u64()?;
        entries.push((name.clone(), sequence));
        previous = Some(name);
    }
    data.done()?;
    Ok(entries)
}

/// Every saved sequence must exist in the recovered index.
pub(crate) fn check_sequences(entries: &[(Vec<u8>, u64)], sequence: u64) -> Result<()> {
    if let Some((_, saved)) = entries.iter().find(|(_, saved)| *saved > sequence) {
        return Err(Error::corrupt(format!(
            "saved read point sequence {saved} exceeds store sequence {sequence}"
        )));
    }
    Ok(())
}
