mod format;
mod publish;

use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Write};
use std::path::Path;

use crate::index::DiskIndex;
use crate::value::Segments;
use crate::{Error, Result};

use super::audit::{audit_store, AuditOptions};
use format::{ArchiveReader, ArchiveWriter, Member};
use publish::{ArchiveOutput, RestoreDirectory};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveReport {
    pub members: usize,
    pub payload_bytes: u64,
}

pub fn backup_store(root: impl AsRef<Path>, archive: impl AsRef<Path>) -> Result<ArchiveReport> {
    let root = fs::canonicalize(root)?;
    let archive = archive.as_ref();
    let destination_parent = fs::canonicalize(publish::parent_of(archive))?;
    if destination_parent.starts_with(&root) {
        return Err(Error::invalid("backup destination must be outside the store directory"));
    }
    let lock = OpenOptions::new().read(true).open(root.join("LOCK"))?;
    lock.try_lock_shared().map_err(|error| Error::Busy(format!("offline backup needs an idle store: {error}")))?;
    let audit = audit_store(&root, AuditOptions { max_findings: 0, journal_frames: 0 })?;
    if audit.invalid_findings != 0 {
        return Err(Error::corrupt(format!("cannot back up store with {} integrity findings", audit.invalid_findings)));
    }
    let members = inventory(&root)?;
    let last = archive.file_name().ok_or_else(|| Error::invalid("archive needs a file name"))?;
    let (staging, file) = ArchiveOutput::new(&destination_parent.join(last))?;
    let mut file = BufWriter::new(file);
    let report = {
        let mut writer = ArchiveWriter::new(&mut file, members.len())?;
        for member in members {
            let input = File::open(root.join(member.path()))?;
            writer.add(member, input)?;
        }
        writer.finish()?
    };
    file.flush()?;
    file.get_ref().sync_all()?;
    drop(file);
    staging.publish()?;
    drop(lock);
    Ok(report)
}

pub fn restore_store(archive: impl AsRef<Path>, destination: impl AsRef<Path>) -> Result<ArchiveReport> {
    let archive = File::open(archive)?;
    let mut archive = ArchiveReader::new(BufReader::new(archive))?;
    let staging = RestoreDirectory::new(destination.as_ref())?;
    fs::create_dir(staging.path().join("values"))?;
    fs::create_dir(staging.path().join("index"))?;
    while let Some((member, size)) = archive.next()? {
        let path = staging.path().join(member.path());
        let mut file = BufWriter::new(crate::codec::open_new(&path)?);
        archive.copy_current(size, &mut file)?;
        file.flush()?;
        file.get_ref().sync_all()?;
    }
    let report = archive.finish()?;
    crate::codec::open_new(&staging.path().join("LOCK"))?.sync_all()?;
    crate::codec::sync_dir(&staging.path().join("index"))?;
    crate::codec::sync_dir(&staging.path().join("values"))?;
    crate::codec::sync_dir(staging.path())?;
    let audit = audit_store(staging.path(), AuditOptions { max_findings: 0, journal_frames: 0 })?;
    if audit.invalid_findings != 0 {
        return Err(Error::corrupt("restored directory has integrity errors"));
    }
    staging.publish()?;
    Ok(report)
}

fn inventory(root: &Path) -> Result<Vec<Member>> {
    let disk = DiskIndex::open_existing(root.join("index"))?;
    let values = Segments::open_existing(root.join("values"))?;
    let mut members = vec![Member::Catalog, Member::Journal];
    if root.join("points.wp").exists() {
        members.push(Member::Points);
    }
    members.extend(disk.catalog().runs.iter().map(|run| Member::Run(run.id)));
    members.extend(values.list()?.into_iter().map(|file| Member::Segment(file.id)));
    Ok(members)
}
