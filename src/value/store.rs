use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::codec::{
    checksum, number_from_filename, open_new, read_frame, require_frame, sync_dir, write_frame,
    FrameState,
};
use crate::{Error, Result};

use super::format::{Record, MAX_RECORD_BYTES, RECORD_MAGIC};
use super::{Reference, SegmentRecord};

const SEGMENT_MAGIC: [u8; 8] = *b"WWSEG001";
const SUFFIX: &str = ".vlog";
pub const SEGMENT_HEADER_BYTES: u64 = 24;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentInfo {
    pub id: u64,
    pub bytes: u64,
}

struct Active {
    id: u64,
    length: u64,
    file: File,
}

/// Structured failure of a physical value read.
///
/// The committed index names a frame by [`Reference`]. A read can fail in three
/// distinct ways that salvage tooling must keep separate: the owning segment
/// file is absent, the frame exists but its recorded identity does not match
/// the committed reference, or the frame itself cannot be decoded. Every
/// variant also maps back to [`Error::Corrupt`] so the operational open path
/// still refuses any damaged committed reference.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadFault {
    /// The referenced segment file does not exist on disk.
    MissingFile { segment: u64, detail: String },
    /// A frame was found, but its checksum, owner, version or size disagrees
    /// with the committed reference.
    IdentityMismatch { segment: u64, offset: u64, detail: String },
    /// The segment or frame cannot be decoded at all (header, truncation,
    /// frame checksum or record encoding).
    Unreadable { segment: u64, offset: u64, detail: String },
}

impl ReadFault {
    fn missing(segment: u64, detail: impl Into<String>) -> Self {
        Self::MissingFile { segment, detail: detail.into() }
    }

    fn mismatch(segment: u64, offset: u64, detail: impl Into<String>) -> Self {
        Self::IdentityMismatch { segment, offset, detail: detail.into() }
    }

    fn unreadable(segment: u64, offset: u64, detail: impl Into<String>) -> Self {
        Self::Unreadable { segment, offset, detail: detail.into() }
    }

    pub fn segment(&self) -> u64 {
        match self {
            Self::MissingFile { segment, .. }
            | Self::IdentityMismatch { segment, .. }
            | Self::Unreadable { segment, .. } => *segment,
        }
    }

    pub fn offset(&self) -> Option<u64> {
        match self {
            Self::MissingFile { .. } => None,
            Self::IdentityMismatch { offset, .. } | Self::Unreadable { offset, .. } => Some(*offset),
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::MissingFile { detail, .. }
            | Self::IdentityMismatch { detail, .. }
            | Self::Unreadable { detail, .. } => detail,
        }
    }
}

impl fmt::Display for ReadFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.detail())
    }
}

impl std::error::Error for ReadFault {}

impl From<ReadFault> for Error {
    fn from(fault: ReadFault) -> Self {
        Error::corrupt(fault.detail().to_owned())
    }
}

pub struct Segments {
    directory: PathBuf,
    target: u64,
    active: Option<Active>,
    next: u64,
    dirty: BTreeMap<u64, File>,
}

impl Segments {
    pub(crate) fn open(directory: PathBuf, target: u64) -> Result<Self> {
        fs::create_dir_all(&directory)?;
        Self::at_path(directory, target)
    }

    pub(crate) fn open_existing(directory: PathBuf) -> Result<Self> {
        Self::at_path(directory, 0)
    }

    fn at_path(directory: PathBuf, target: u64) -> Result<Self> {
        let found = Self::list_in(&directory)?;
        let next = found
            .last()
            .map_or(0, |info| info.id)
            .checked_add(1)
            .ok_or_else(|| Error::limit("segment identifier exhausted"))?;
        Ok(Self {
            directory,
            target,
            active: None,
            next,
            dirty: BTreeMap::new(),
        })
    }

    fn path_for(directory: &Path, id: u64) -> PathBuf {
        directory.join(format!("{id:020}{SUFFIX}"))
    }

    fn list_in(directory: &Path) -> Result<Vec<SegmentInfo>> {
        let mut segments = Vec::new();
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name
                .to_str()
                .and_then(|name| number_from_filename(name, SUFFIX))
            else {
                continue;
            };
            if !entry.file_type()?.is_file() {
                return Err(Error::corrupt(format!("segment {id} is not a regular file")));
            }
            segments.push(SegmentInfo {
                id,
                bytes: entry.metadata()?.len(),
            });
        }
        segments.sort_unstable_by_key(|info| info.id);
        Ok(segments)
    }

    pub fn list(&self) -> Result<Vec<SegmentInfo>> {
        Self::list_in(&self.directory)
    }

    pub fn active_id(&self) -> Option<u64> {
        self.active.as_ref().map(|active| active.id)
    }

    pub(crate) fn rotate(&mut self) -> Result<u64> {
        // A sealed segment no longer needs a held dirty descriptor.
        self.sync_data()?;
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| Error::limit("segment identifier exhausted"))?;
        let mut file = open_new(&Self::path_for(&self.directory, id))?;
        let mut header = [0u8; SEGMENT_HEADER_BYTES as usize];
        header[..8].copy_from_slice(&SEGMENT_MAGIC);
        header[8..16].copy_from_slice(&id.to_le_bytes());
        let crc = checksum(&header[..20]);
        header[20..24].copy_from_slice(&crc.to_le_bytes());
        file.write_all(&header)?;
        file.sync_all()?;
        sync_dir(&self.directory)?;
        self.active = Some(Active {
            id,
            length: SEGMENT_HEADER_BYTES,
            file,
        });
        Ok(id)
    }

    pub(crate) fn append(&mut self, key: &[u8], version: u64, bytes: &[u8]) -> Result<Reference> {
        let record = Record { key, version, bytes }.encode()?;
        let length = record.len() as u64 + crate::codec::FRAME_OVERHEAD;
        let rotate = match &self.active {
            None => true,
            Some(active) => {
                active.length > SEGMENT_HEADER_BYTES
                    && active.length.saturating_add(length) > self.target
            }
        };
        if rotate {
            self.rotate()?;
        }
        let active = self.active.as_mut().expect("rotation installs active segment");
        let offset = active.length;
        let status = write_frame(&mut active.file, RECORD_MAGIC, &record)?;
        active.length += length;
        if let std::collections::btree_map::Entry::Vacant(entry) = self.dirty.entry(active.id) {
            entry.insert(active.file.try_clone()?);
        }
        Ok(Reference {
            segment: active.id,
            offset,
            size: bytes.len() as u32,
            checksum: status,
        })
    }

    pub(crate) fn sync_data(&mut self) -> Result<()> {
        for file in self.dirty.values() {
            file.sync_data()?;
        }
        self.dirty.clear();
        Ok(())
    }

    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    fn open_checked(
        directory: &Path,
        id: u64,
        offset: u64,
    ) -> std::result::Result<File, ReadFault> {
        let path = Self::path_for(directory, id);
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(ReadFault::missing(
                    id,
                    format!("referenced segment {id} is missing"),
                ));
            }
            Err(error) => return Err(ReadFault::unreadable(id, offset, error.to_string())),
        };
        let mut header = [0u8; SEGMENT_HEADER_BYTES as usize];
        if let Err(error) = file.read_exact(&mut header) {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                return Err(ReadFault::unreadable(
                    id,
                    offset,
                    format!("segment {id} has an incomplete header"),
                ));
            }
            return Err(ReadFault::unreadable(id, offset, error.to_string()));
        }
        let stored_id = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(header[20..24].try_into().unwrap());
        if header[..8] != SEGMENT_MAGIC
            || stored_id != id
            || header[16..20] != [0; 4]
            || checksum(&header[..20]) != stored_crc
        {
            return Err(ReadFault::mismatch(
                id,
                offset,
                format!("segment {id} header identity"),
            ));
        }
        Ok(file)
    }

    /// Read a committed reference and verify its full physical identity.
    ///
    /// Failures stay classified as [`ReadFault`] instead of collapsing into a
    /// generic corruption error, so read-only salvage callers can tell a
    /// missing segment file from a frame whose owner, version, size or
    /// checksum does not match the committed reference. This routine never
    /// opens files for writing and never modifies the segment directory.
    pub fn probe_at(
        directory: &Path,
        reference: Reference,
        key: &[u8],
        version: u64,
    ) -> std::result::Result<Vec<u8>, ReadFault> {
        let label = format!("segment {}", reference.segment);
        let mut file = Self::open_checked(directory, reference.segment, reference.offset)?;
        let length = file
            .metadata()
            .map_err(|error| {
                ReadFault::unreadable(reference.segment, reference.offset, error.to_string())
            })?
            .len();
        if reference.offset < SEGMENT_HEADER_BYTES {
            return Err(ReadFault::mismatch(
                reference.segment,
                reference.offset,
                format!("{label} reference points inside header"),
            ));
        }
        let frame = match require_frame(
            &mut file,
            RECORD_MAGIC,
            reference.offset,
            length,
            MAX_RECORD_BYTES,
            &label,
        ) {
            Ok(frame) => frame,
            Err(error) => {
                return Err(ReadFault::unreadable(
                    reference.segment,
                    reference.offset,
                    error.to_string(),
                ))
            }
        };
        let record = match Record::decode(&frame.bytes) {
            Ok(record) => record,
            Err(error) => {
                return Err(ReadFault::unreadable(
                    reference.segment,
                    reference.offset,
                    error.to_string(),
                ))
            }
        };
        if reference.checksum != frame.checksum
            || record.bytes.len() != reference.size as usize
            || record.version != version
            || record.key != key
        {
            return Err(ReadFault::mismatch(
                reference.segment,
                reference.offset,
                format!("{label} reference identity at offset {}", reference.offset),
            ));
        }
        Ok(record.bytes.to_vec())
    }

    pub fn read_at(
        directory: &Path,
        reference: Reference,
        key: &[u8],
        version: u64,
    ) -> Result<Vec<u8>> {
        Ok(Self::probe_at(directory, reference, key, version)?)
    }

    pub(crate) fn remove(&mut self, id: u64) -> Result<u64> {
        if self.active_id() == Some(id) || self.dirty.contains_key(&id) {
            return Err(Error::Conflict(format!("segment {id} is still writable")));
        }
        let path = Self::path_for(&self.directory, id);
        let bytes = fs::metadata(&path)?.len();
        fs::remove_file(path)?;
        sync_dir(&self.directory)?;
        Ok(bytes)
    }

    pub fn inspect(&self, id: u64, after: u64, limit: usize) -> Result<Vec<SegmentRecord>> {
        if limit == 0 || limit > 4096 {
            return Err(Error::invalid("segment record limit must be 1..4096"));
        }
        let mut file = Self::open_checked(&self.directory, id, SEGMENT_HEADER_BYTES)?;
        let length = file.seek(SeekFrom::End(0))?;
        let label = format!("segment {id}");
        let mut records = Vec::new();
        let mut offset = SEGMENT_HEADER_BYTES;
        while records.len() < limit {
            let frame = match read_frame(
                &mut file,
                RECORD_MAGIC,
                offset,
                length,
                MAX_RECORD_BYTES,
                &label,
            )? {
                FrameState::End | FrameState::Torn => break,
                FrameState::Complete(frame) => frame,
            };
            if offset >= after {
                let record = Record::decode(&frame.bytes)?;
                records.push(SegmentRecord {
                    reference: Reference {
                        segment: id,
                        offset,
                        size: record.bytes.len() as u32,
                        checksum: frame.checksum,
                    },
                    key: record.key.to_vec(),
                    version: record.version,
                });
            }
            offset = frame.end;
        }
        Ok(records)
    }

    pub(crate) fn walk(
        &self,
        id: u64,
        mut visit: impl FnMut(u64, u64, Reference, &[u8], u64) -> Result<()>,
    ) -> Result<(u64, bool)> {
        let mut file = Self::open_checked(&self.directory, id, SEGMENT_HEADER_BYTES)?;
        let length = file.metadata()?.len();
        let label = format!("segment {id}");
        let mut offset = SEGMENT_HEADER_BYTES;
        loop {
            let frame = match read_frame(
                &mut file,
                RECORD_MAGIC,
                offset,
                length,
                MAX_RECORD_BYTES,
                &label,
            )? {
                FrameState::End => return Ok((offset, true)),
                FrameState::Torn => return Ok((offset, false)),
                FrameState::Complete(frame) => frame,
            };
            let record = Record::decode(&frame.bytes)?;
            let reference = Reference {
                segment: id,
                offset,
                size: record.bytes.len() as u32,
                checksum: frame.checksum,
            };
            visit(offset, frame.end, reference, record.key, record.version)?;
            offset = frame.end;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    // The crate has no external dependencies, so tests build their own
    // throwaway directory instead of pulling in a tempfile crate.
    static WORK_ID: AtomicU64 = AtomicU64::new(0);

    struct WorkDir(PathBuf);

    impl WorkDir {
        fn new() -> Self {
            let id = WORK_ID.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "walweave-probe-{}-{}-{}",
                std::process::id(),
                std::panic::Location::caller().line(),
                id
            ));
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for WorkDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_segment(directory: &Path, id: u64, records: &[Record<'_>]) -> Reference {
        let path = Segments::path_for(directory, id);
        let mut file = open_new(&path).unwrap();
        let mut header = [0u8; SEGMENT_HEADER_BYTES as usize];
        header[..8].copy_from_slice(&SEGMENT_MAGIC);
        header[8..16].copy_from_slice(&id.to_le_bytes());
        let crc = checksum(&header[..20]);
        header[20..24].copy_from_slice(&crc.to_le_bytes());
        file.write_all(&header).unwrap();
        let mut last = None;
        for record in records {
            let owned = Record { key: record.key, version: record.version, bytes: record.bytes };
            let payload = owned.encode().unwrap();
            let checksum = write_frame(&mut file, RECORD_MAGIC, &payload).unwrap();
            last = Some(Reference {
                segment: id,
                offset: SEGMENT_HEADER_BYTES,
                size: record.bytes.len() as u32,
                checksum,
            });
        }
        file.sync_all().unwrap();
        last.unwrap()
    }

    #[test]
    fn probe_classifies_missing_segment_file() {
        let work = WorkDir::new();
        let reference = Reference { segment: 7, offset: SEGMENT_HEADER_BYTES, size: 1, checksum: 9 };
        let fault = Segments::probe_at(&work.0, reference, b"k", 1).unwrap_err();
        assert!(matches!(
            fault,
            ReadFault::MissingFile { segment, .. } if segment == 7
        ));
        // Every read fault still presents as corruption to operational callers.
        assert!(matches!(Error::from(fault), Error::Corrupt(_)));
    }

    #[test]
    fn probe_accepts_a_fully_verified_frame() {
        let work = WorkDir::new();
        let reference = write_segment(&work.0, 3, &[Record { key: b"k", version: 4, bytes: b"abc" }]);
        let bytes = Segments::probe_at(&work.0, reference, b"k", 4).unwrap();
        assert_eq!(bytes, b"abc");
    }

    #[test]
    fn probe_reports_identity_mismatch_when_owner_disagrees() {
        let work = WorkDir::new();
        // The frame is checksum-valid and owned by key b"k" at version 4; the
        // caller asks for a different committed identity.
        let reference = write_segment(&work.0, 3, &[Record { key: b"k", version: 4, bytes: b"abc" }]);
        let fault = Segments::probe_at(&work.0, reference, b"other", 4).unwrap_err();
        assert!(matches!(
            fault,
            ReadFault::IdentityMismatch { segment, offset, .. }
                if segment == 3 && offset == SEGMENT_HEADER_BYTES
        ));

        let fault = Segments::probe_at(&work.0, reference, b"k", 9).unwrap_err();
        assert!(matches!(fault, ReadFault::IdentityMismatch { .. }));
    }

    #[test]
    fn probe_reports_identity_mismatch_when_size_disagrees() {
        let work = WorkDir::new();
        let mut reference =
            write_segment(&work.0, 3, &[Record { key: b"k", version: 4, bytes: b"abc" }]);
        reference.size = 2;
        let fault = Segments::probe_at(&work.0, reference, b"k", 4).unwrap_err();
        assert!(matches!(fault, ReadFault::IdentityMismatch { .. }));
    }

    #[test]
    fn probe_reports_unreadable_for_a_torn_frame() {
        let work = WorkDir::new();
        let reference = write_segment(&work.0, 3, &[Record { key: b"k", version: 4, bytes: b"abc" }]);
        let path = Segments::path_for(&work.0, 3);
        let len = fs::metadata(&path).unwrap().len();
        // Drop the final checksum bytes, leaving a truncated frame.
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 2)
            .unwrap();
        let fault = Segments::probe_at(&work.0, reference, b"k", 4).unwrap_err();
        assert!(matches!(
            fault,
            ReadFault::Unreadable { segment, offset, .. }
                if segment == 3 && offset == SEGMENT_HEADER_BYTES
        ));
    }

    #[test]
    fn probe_reports_unreadable_when_segment_header_is_damaged() {
        let work = WorkDir::new();
        let reference = write_segment(&work.0, 3, &[Record { key: b"k", version: 4, bytes: b"abc" }]);
        let path = Segments::path_for(&work.0, 3);
        let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(b"XXSEG001").unwrap();
        file.sync_all().unwrap();
        let fault = Segments::probe_at(&work.0, reference, b"k", 4).unwrap_err();
        assert!(matches!(fault, ReadFault::IdentityMismatch { segment, .. } if segment == 3));
    }
}
