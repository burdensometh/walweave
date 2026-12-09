use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::codec::{
    checksum, number_from_filename, open_new, read_frame, require_frame, sync_dir, write_frame,
    Checksum, FrameState,
};
use crate::{Error, Result};

use super::format::{Record, MAX_RECORD_BYTES, RECORD_MAGIC, RECORD_META};
use super::{Reference, SegmentRecord};

const SEGMENT_MAGIC: [u8; 8] = *b"WWSEG001";
const SUFFIX: &str = ".vlog";
pub const SEGMENT_HEADER_BYTES: u64 = 24;
const STREAM_CHUNK: usize = 64 * 1024;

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

    pub fn read_at(
        directory: &Path,
        reference: Reference,
        key: &[u8],
        version: u64,
    ) -> Result<Vec<u8>> {
        let mut file = Self::checked_file(directory, reference.segment)?;
        let length = file.metadata()?.len();
        let label = format!("segment {}", reference.segment);
        if reference.offset < SEGMENT_HEADER_BYTES {
            return Err(Error::corrupt(format!("{label} reference points inside header")));
        }
        let frame = require_frame(
            &mut file,
            RECORD_MAGIC,
            reference.offset,
            length,
            MAX_RECORD_BYTES,
            &label,
        )?;
        let record = Record::decode(&frame.bytes)?;
        if reference.checksum != frame.checksum
            || record.bytes.len() != reference.size as usize
            || record.version != version
            || record.key != key
        {
            return Err(Error::corrupt(format!(
                "{label} reference identity at offset {}",
                reference.offset
            )));
        }
        Ok(record.bytes.to_vec())
    }

    /// Read a byte range of a value while validating the whole physical frame.
    ///
    /// The frame is streamed in fixed-size chunks so memory stays proportional
    /// to the requested range rather than the stored value. The caller checks
    /// the range against the indexed value size; here a range past the
    /// referenced value indicates an inconsistent reference.
    pub fn read_range_at(
        directory: &Path,
        reference: Reference,
        key: &[u8],
        version: u64,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>> {
        let mut file = Self::checked_file(directory, reference.segment)?;
        let file_len = file.metadata()?.len();
        let label = format!("segment {}", reference.segment);
        if reference.offset < SEGMENT_HEADER_BYTES {
            return Err(Error::corrupt(format!("{label} reference points inside header")));
        }
        let size = reference.size as usize;
        let payload = RECORD_META + key.len() + size;
        let end = reference
            .offset
            .checked_add(payload as u64 + crate::codec::FRAME_OVERHEAD)
            .ok_or_else(|| Error::corrupt(format!("{label} reference frame overflows")))?;
        if end > file_len {
            return Err(Error::corrupt(format!(
                "{label} missing or truncated at offset {}",
                reference.offset
            )));
        }
        let range_end = offset
            .checked_add(length)
            .filter(|end| *end <= size as u64)
            .ok_or_else(|| Error::corrupt(format!("{label} range exceeds referenced value")))?;

        file.seek(SeekFrom::Start(reference.offset))?;
        let mut header = [0u8; 8];
        file.read_exact(&mut header)?;
        if header[..4] != RECORD_MAGIC
            || payload > MAX_RECORD_BYTES
            || u32::from_le_bytes(header[4..].try_into().unwrap()) as usize != payload
        {
            return Err(Error::corrupt(format!(
                "{label} reference identity at offset {}",
                reference.offset
            )));
        }

        // Record identity: version, owner key and value length.
        let mut meta = vec![0u8; RECORD_META + key.len()];
        file.read_exact(&mut meta)?;
        let mut integrity = Checksum::new();
        integrity.update(&meta);
        let stored_version = u64::from_le_bytes(meta[..8].try_into().unwrap());
        let key_length = u32::from_le_bytes(meta[8..12].try_into().unwrap()) as usize;
        let value_length =
            u32::from_le_bytes(meta[12 + key.len()..RECORD_META + key.len()].try_into().unwrap());
        if stored_version != version
            || key_length != key.len()
            || &meta[12..12 + key.len()] != key
            || value_length != reference.size
        {
            return Err(Error::corrupt(format!(
                "{label} reference identity at offset {}",
                reference.offset
            )));
        }

        // Stream the value once for the checksum, keeping only the range.
        let mut output = Vec::with_capacity(length as usize);
        let mut buffer = [0u8; STREAM_CHUNK];
        let mut position = 0u64;
        while position < size as u64 {
            let take = ((size as u64) - position).min(STREAM_CHUNK as u64) as usize;
            file.read_exact(&mut buffer[..take])?;
            integrity.update(&buffer[..take]);
            let chunk_end = position + take as u64;
            if chunk_end > offset && position < range_end {
                let start = offset.max(position);
                let stop = chunk_end.min(range_end);
                output.extend_from_slice(
                    &buffer[(start - position) as usize..(stop - position) as usize],
                );
            }
            position = chunk_end;
        }
        let mut stored = [0u8; 4];
        file.read_exact(&mut stored)?;
        let integrity = integrity.finish();
        if integrity != u32::from_le_bytes(stored) || integrity != reference.checksum {
            return Err(Error::corrupt(format!(
                "{label} checksum at offset {}",
                reference.offset
            )));
        }
        Ok(output)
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
        let mut file = Self::checked_file(&self.directory, id)?;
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
