use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};

use crate::{Error, Result};

pub(crate) const FRAME_OVERHEAD: u64 = 12;
const HEADER_LEN: usize = 8;

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut value = index as u32;
        let mut bit = 0;
        while bit < 8 {
            value = if value & 1 == 1 {
                (value >> 1) ^ 0xedb8_8320
            } else {
                value >> 1
            };
            bit += 1;
        }
        table[index] = value;
        index += 1;
    }
    table
}

pub(crate) struct Checksum(u32);

impl Checksum {
    pub(crate) fn new() -> Self {
        Self(u32::MAX)
    }

    pub(crate) fn update(&mut self, bytes: &[u8]) {
        const TABLE: [u32; 256] = crc_table();
        for byte in bytes {
            self.0 = (self.0 >> 8) ^ TABLE[((self.0 as u8) ^ byte) as usize];
        }
    }

    pub(crate) fn finish(&self) -> u32 {
        !self.0
    }
}

pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    let mut value = Checksum::new();
    value.update(bytes);
    value.finish()
}

pub(crate) struct Encoder {
    data: Vec<u8>,
}

impl Encoder {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            data: Vec::with_capacity(capacity),
        }
    }

    pub(crate) fn byte(&mut self, value: u8) {
        self.data.push(value);
    }

    pub(crate) fn u32(&mut self, value: u32) {
        self.raw(&value.to_le_bytes());
    }

    pub(crate) fn u64(&mut self, value: u64) {
        self.raw(&value.to_le_bytes());
    }

    pub(crate) fn raw(&mut self, value: &[u8]) {
        self.data.extend_from_slice(value);
    }

    pub(crate) fn sized(&mut self, value: &[u8]) -> Result<()> {
        let length = u32::try_from(value.len()).map_err(|_| Error::limit("field too large"))?;
        self.u32(length);
        self.raw(value);
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.data
    }
}

pub(crate) struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
    label: &'static str,
}

impl<'a> Decoder<'a> {
    pub(crate) fn new(bytes: &'a [u8], label: &'static str) -> Self {
        Self {
            bytes,
            position: 0,
            label,
        }
    }

    pub(crate) fn raw(&mut self, length: usize) -> Result<&'a [u8]> {
        if length > self.bytes.len() - self.position {
            return Err(Error::corrupt(format!("truncated {}", self.label)));
        }
        let start = self.position;
        self.position += length;
        Ok(&self.bytes[start..self.position])
    }

    pub(crate) fn byte(&mut self) -> Result<u8> {
        Ok(self.raw(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.raw(4)?.try_into().unwrap()))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.raw(8)?.try_into().unwrap()))
    }

    pub(crate) fn sized(&mut self, max: usize) -> Result<&'a [u8]> {
        let length = self.u32()? as usize;
        if length > max {
            return Err(Error::corrupt(format!(
                "{} length {} exceeds {}",
                self.label, length, max
            )));
        }
        self.raw(length)
    }

    pub(crate) fn rest(&mut self) -> &'a [u8] {
        let start = self.position;
        self.position = self.bytes.len();
        &self.bytes[start..]
    }

    pub(crate) fn done(self) -> Result<()> {
        if self.position != self.bytes.len() {
            return Err(Error::corrupt(format!("trailing bytes in {}", self.label)));
        }
        Ok(())
    }
}

pub(crate) fn open_new(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).read(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    Ok(options.open(path)?)
}

pub(crate) fn durable_directory(path: &Path) -> Result<PathBuf> {
    let path = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut missing = Vec::new();
    let mut existing = path.as_path();
    let mut destination = loop {
        match fs::metadata(existing) {
            Ok(metadata) if metadata.is_dir() => break fs::canonicalize(existing)?,
            Ok(_) => return Err(Error::invalid(format!("{} is not a directory", existing.display()))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let name = existing
                    .file_name()
                    .ok_or_else(|| Error::invalid("store needs a directory path"))?;
                missing.push(name.to_owned());
                existing = existing
                    .parent()
                    .ok_or_else(|| Error::invalid("store needs an existing ancestor"))?;
            }
            Err(error) => return Err(error.into()),
        }
    };
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    for name in missing.into_iter().rev() {
        let next = destination.join(name);
        match builder.create(&next) {
            Ok(()) => sync_dir(&destination)?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists && next.is_dir() => {
                sync_dir(&destination)?;
            }
            Err(error) => return Err(error.into()),
        }
        destination = next;
    }
    Ok(destination)
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub(crate) fn write_frame(
    writer: &mut impl Write,
    magic: [u8; 4],
    payload: &[u8],
) -> Result<u32> {
    let length = u32::try_from(payload.len()).map_err(|_| Error::limit("frame too large"))?;
    let integrity = checksum(payload);
    writer.write_all(&magic)?;
    writer.write_all(&length.to_le_bytes())?;
    writer.write_all(payload)?;
    writer.write_all(&integrity.to_le_bytes())?;
    Ok(integrity)
}

pub(crate) struct Frame {
    pub(crate) magic: [u8; 4],
    pub(crate) bytes: Vec<u8>,
    pub(crate) checksum: u32,
    pub(crate) end: u64,
}

pub(crate) enum FrameState {
    End,
    Torn,
    Complete(Frame),
}

pub(crate) fn read_frame<R: Read + Seek>(
    reader: &mut R,
    magic: [u8; 4],
    offset: u64,
    file_len: u64,
    max: usize,
    label: &str,
) -> Result<FrameState> {
    read_frame_any(reader, &[magic], offset, file_len, max, label)
}

/// Read a frame whose payload magic may be any of the supplied values.
pub(crate) fn read_frame_any<R: Read + Seek>(
    reader: &mut R,
    magics: &[[u8; 4]],
    offset: u64,
    file_len: u64,
    max: usize,
    label: &str,
) -> Result<FrameState> {
    if offset == file_len {
        return Ok(FrameState::End);
    }
    if offset > file_len {
        return Err(Error::corrupt(format!("{label} offset beyond file")));
    }
    let remaining = file_len - offset;
    if remaining < HEADER_LEN as u64 {
        return Ok(FrameState::Torn);
    }

    reader.seek(SeekFrom::Start(offset))?;
    let mut header = [0u8; HEADER_LEN];
    reader.read_exact(&mut header)?;
    let magic: [u8; 4] = header[..4].try_into().unwrap();
    if !magics.contains(&magic) {
        return Err(Error::corrupt(format!("{label} magic at offset {offset}")));
    }
    let length = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
    if length > max {
        return Err(Error::corrupt(format!(
            "{label} length {length} exceeds {max} at offset {offset}"
        )));
    }
    let footprint = length as u64 + FRAME_OVERHEAD;
    if remaining < footprint {
        return Ok(FrameState::Torn);
    }

    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes)?;
    let mut stored = [0u8; 4];
    reader.read_exact(&mut stored)?;
    let integrity = u32::from_le_bytes(stored);
    if checksum(&bytes) != integrity {
        return Err(Error::corrupt(format!("{label} checksum at offset {offset}")));
    }
    Ok(FrameState::Complete(Frame {
        magic,
        bytes,
        checksum: integrity,
        end: offset + footprint,
    }))
}

pub(crate) fn require_frame<R: Read + Seek>(
    reader: &mut R,
    magic: [u8; 4],
    offset: u64,
    file_len: u64,
    max: usize,
    label: &str,
) -> Result<Frame> {
    match read_frame(reader, magic, offset, file_len, max, label)? {
        FrameState::Complete(frame) => Ok(frame),
        FrameState::End | FrameState::Torn => Err(Error::corrupt(format!(
            "{label} missing or truncated at offset {offset}"
        ))),
    }
}

/// Like [`require_frame`] but a frame may carry any of the accepted magics.
pub(crate) fn require_any_frame<R: Read + Seek>(
    reader: &mut R,
    magics: &[[u8; 4]],
    offset: u64,
    file_len: u64,
    max: usize,
    label: &str,
) -> Result<Frame> {
    match read_frame_any(reader, magics, offset, file_len, max, label)? {
        FrameState::Complete(frame) => Ok(frame),
        FrameState::End | FrameState::Torn => Err(Error::corrupt(format!(
            "{label} missing or truncated at offset {offset}"
        ))),
    }
}

pub(crate) fn number_from_filename(name: &str, extension: &str) -> Option<u64> {
    let raw = name.strip_suffix(extension)?;
    if raw.len() != 20 || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let number = raw.parse().ok()?;
    if number == 0 {
        return None;
    }
    Some(number)
}
