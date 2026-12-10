use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::codec::{
    checksum, number_from_filename, open_new, read_frame_any, require_any_frame, sync_dir,
    write_frame, Frame, FrameState,
};
use crate::{Error, Result};

use super::format::{Record, StoredValue, MAX_RECORD_BYTES, PACKED_RECORD_MAGIC, RECORD_MAGIC};
use super::{Reference, SegmentRecord};

const RECORD_MAGICS: [[u8; 4]; 2] = [RECORD_MAGIC, PACKED_RECORD_MAGIC];

fn packed_magic(packed: bool) -> [u8; 4] {
    if packed { PACKED_RECORD_MAGIC } else { RECORD_MAGIC }
}

fn record_kind(frame: &Frame) -> bool {
    frame.magic == PACKED_RECORD_MAGIC
}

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

/// A freshly appended record: its reference plus the payload bytes stored.
pub(crate) struct Appended {
    pub(crate) reference: Reference,
    pub(crate) stored_len: u32,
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
        let value = StoredValue::literal(bytes.to_vec());
        Ok(self.append_stored(key, version, &value)?.reference)
    }

    /// Re-store a value, choosing compression for its payload. Used when cold
    /// values are moved during cleaning.
    pub(crate) fn append_compressed(
        &mut self,
        key: &[u8],
        version: u64,
        bytes: &[u8],
    ) -> Result<Appended> {
        let value = StoredValue::compressed(bytes.to_vec());
        self.append_stored(key, version, &value)
    }

    fn append_stored(&mut self, key: &[u8], version: u64, value: &StoredValue) -> Result<Appended> {
        let record = Record::encode(key, version, value)?;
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
        let magic = if value.packed { PACKED_RECORD_MAGIC } else { RECORD_MAGIC };
        let status = write_frame(&mut active.file, magic, &record)?;
        active.length += length;
        if let std::collections::btree_map::Entry::Vacant(entry) = self.dirty.entry(active.id) {
            entry.insert(active.file.try_clone()?);
        }
        Ok(Appended {
            reference: Reference::new(active.id, offset, value.payload_len(), status, value.packed),
            stored_len: value.encoded_len(),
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

    fn checked_file(directory: &Path, id: u64) -> Result<File> {
        let path = Self::path_for(directory, id);
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(Error::corrupt(format!("referenced segment {id} is missing")));
            }
            Err(error) => return Err(error.into()),
        };
        let mut header = [0u8; SEGMENT_HEADER_BYTES as usize];
        if let Err(error) = file.read_exact(&mut header) {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                return Err(Error::corrupt(format!("segment {id} has an incomplete header")));
            }
            return Err(error.into());
        }
        let stored_id = u64::from_le_bytes(header[8..16].try_into().unwrap());
        let stored_crc = u32::from_le_bytes(header[20..24].try_into().unwrap());
        if header[..8] != SEGMENT_MAGIC
            || stored_id != id
            || header[16..20] != [0; 4]
            || checksum(&header[..20]) != stored_crc
        {
            return Err(Error::corrupt(format!("segment {id} header identity")));
        }
        Ok(file)
    }

    fn read_frame_at(directory: &Path, reference: Reference) -> Result<Frame> {
        let mut file = Self::checked_file(directory, reference.segment)?;
        let length = file.metadata()?.len();
        let label = format!("segment {}", reference.segment);
        if reference.offset < SEGMENT_HEADER_BYTES {
            return Err(Error::corrupt(format!("{label} reference points inside header")));
        }
        let frame = require_any_frame(
            &mut file,
            &RECORD_MAGICS,
            reference.offset,
            length,
            MAX_RECORD_BYTES,
            &label,
        )?;
        if frame.magic != packed_magic(reference.packed()) {
            return Err(Error::corrupt(format!(
                "{label} record kind at offset {} does not match its reference",
                reference.offset
            )));
        }
        Ok(frame)
    }

    /// Verify that the frame at this address belongs to the expected owner
    /// and carries the expected stored payload size.
    fn check_identity(
        reference: Reference,
        frame: &Frame,
        record: &Record<'_>,
        key: &[u8],
        version: u64,
    ) -> Result<()> {
        if reference.checksum != frame.checksum
            || record.key != key
            || record.version != version
            || record.packed != reference.packed()
            || record.logical != reference.payload_len() as usize
        {
            return Err(Error::corrupt(format!(
                "segment {} reference identity at offset {}",
                reference.segment, reference.offset
            )));
        }
        Ok(())
    }

    pub(crate) fn read_at(
        directory: &Path,
        reference: Reference,
        key: &[u8],
        version: u64,
    ) -> Result<Vec<u8>> {
        let frame = Self::read_frame_at(directory, reference)?;
        let record = Record::decode(&frame.bytes, record_kind(&frame))?;
        Self::check_identity(reference, &frame, &record, key, version)?;
        record.bytes()
    }

    /// Read a value together with the payload byte count its frame currently
    /// stores, so relocation accounting can report the source footprint.
    pub(crate) fn read_stored_at(
        directory: &Path,
        reference: Reference,
        key: &[u8],
        version: u64,
    ) -> Result<(Vec<u8>, u32)> {
        let frame = Self::read_frame_at(directory, reference)?;
        let record = Record::decode(&frame.bytes, record_kind(&frame))?;
        Self::check_identity(reference, &frame, &record, key, version)?;
        let bytes = record.bytes()?;
        Ok((bytes, record.stored.len() as u32))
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
        let mut file = Self::checked_file(&self.directory, id)?;
        let length = file.seek(SeekFrom::End(0))?;
        let label = format!("segment {id}");
        let mut records = Vec::new();
        let mut offset = SEGMENT_HEADER_BYTES;
        while records.len() < limit {
            let frame = match read_frame_any(
                &mut file,
                &RECORD_MAGICS,
                offset,
                length,
                MAX_RECORD_BYTES,
                &label,
            )? {
                FrameState::End | FrameState::Torn => break,
                FrameState::Complete(frame) => frame,
            };
            if offset >= after {
                let record = Record::decode(&frame.bytes, record_kind(&frame))?;
                records.push(SegmentRecord {
                    reference: Reference::new(
                        id,
                        offset,
                        record.logical as u32,
                        frame.checksum,
                        record.packed,
                    ),
                    key: record.key.to_vec(),
                    version: record.version,
                });
            }
            offset = frame.end;
        }
        Ok(records)
    }

    /// Visit each complete frame in a sealed or active segment. The callback
    /// receives the frame offset, end offset, decoded reference, owner key,
    /// version and the payload byte count physically stored in the frame.
    pub(crate) fn walk(
        &self,
        id: u64,
        mut visit: impl FnMut(u64, u64, Reference, &[u8], u64, u32) -> Result<()>,
    ) -> Result<(u64, bool)> {
        let mut file = Self::checked_file(&self.directory, id)?;
        let length = file.metadata()?.len();
        let label = format!("segment {id}");
        let mut offset = SEGMENT_HEADER_BYTES;
        loop {
            let frame = match read_frame_any(
                &mut file,
                &RECORD_MAGICS,
                offset,
                length,
                MAX_RECORD_BYTES,
                &label,
            )? {
                FrameState::End => return Ok((offset, true)),
                FrameState::Torn => return Ok((offset, false)),
                FrameState::Complete(frame) => frame,
            };
            let record = Record::decode(&frame.bytes, record_kind(&frame))?;
            let reference = Reference::new(
                id,
                offset,
                record.logical as u32,
                frame.checksum,
                record.packed,
            );
            visit(
                offset,
                frame.end,
                reference,
                record.key,
                record.version,
                record.stored.len() as u32,
            )?;
            offset = frame.end;
        }
    }
}
