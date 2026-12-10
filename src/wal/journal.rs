use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::codec::{open_new, read_frame, sync_dir, write_frame, FrameState, FRAME_OVERHEAD};
use crate::{Error, Result};

use super::record::{Entry, Operation, MAX_WAL_PAYLOAD, RECORD_MAGIC};

const FILE_MAGIC: &[u8; 8] = b"WWWAL001";
pub const WAL_HEADER_BYTES: u64 = 8;

pub(crate) struct Journal {
    file: File,
    end: u64,
}

pub(crate) struct Replay {
    pub(crate) end: u64,
    pub(crate) file_len: u64,
    pub(crate) last_txid: u64,
    pub(crate) records: u64,
}

impl Replay {
    pub(crate) fn discarded_tail(&self) -> u64 {
        self.file_len - self.end
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalInfo {
    pub checkpoint_offset: u64,
    pub active_offset: u64,
    pub last_txid: u64,
    pub recovered_records: u64,
    pub recovered_tail_bytes: u64,
}

impl Journal {
    pub(crate) fn open(path: &Path, allow_create: bool) -> Result<Self> {
        let file = match OpenOptions::new().read(true).write(true).open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound && allow_create => {
                let mut file = open_new(path)?;
                file.write_all(FILE_MAGIC)?;
                file.sync_all()?;
                if let Some(parent) = path.parent() {
                    sync_dir(parent)?;
                }
                file
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(Error::corrupt("journal is missing from initialized store"));
            }
            Err(error) => return Err(error.into()),
        };
        Self::with_file(file)
    }

    pub(crate) fn open_read_only(path: &Path) -> Result<Self> {
        Self::with_file(File::open(path)?)
    }

    fn with_file(mut file: File) -> Result<Self> {
        file.seek(SeekFrom::Start(0))?;
        let mut header = [0; 8];
        if let Err(error) = file.read_exact(&mut header) {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                return Err(Error::corrupt("journal has incomplete header"));
            }
            return Err(error.into());
        }
        if &header != FILE_MAGIC {
            return Err(Error::corrupt("journal header magic"));
        }
        Ok(Self {
            file,
            end: WAL_HEADER_BYTES,
        })
    }

    pub(crate) fn replay(
        &mut self,
        offset: u64,
        last_txid: u64,
        mut apply: impl FnMut(Entry) -> Result<()>,
    ) -> Result<Replay> {
        self.visit(offset, last_txid, |entry, _, _| apply(entry))
    }

    pub(crate) fn visit(
        &mut self,
        offset: u64,
        last_txid: u64,
        mut apply: impl FnMut(Entry, u64, u64) -> Result<()>,
    ) -> Result<Replay> {
        let file_len = self.file.metadata()?.len();
        if offset < WAL_HEADER_BYTES || offset > file_len {
            return Err(Error::corrupt("checkpoint offset is outside journal"));
        }
        let mut replay = Replay {
            end: offset,
            file_len,
            last_txid,
            records: 0,
        };
        loop {
            let frame = match read_frame(
                &mut self.file,
                RECORD_MAGIC,
                replay.end,
                file_len,
                MAX_WAL_PAYLOAD,
                "journal",
            )? {
                FrameState::Complete(frame) => frame,
                FrameState::End | FrameState::Torn => break,
            };
            let entry = Entry::decode(&frame.bytes)?;
            if replay.last_txid.checked_add(1) != Some(entry.txid) {
                return Err(Error::corrupt(format!(
                    "journal transaction discontinuity at byte {}",
                    replay.end
                )));
            }
            replay.last_txid = entry.txid;
            apply(entry, replay.end, frame.end)?;
            replay.end = frame.end;
            replay.records += 1;
        }
        Ok(replay)
    }

    pub(crate) fn adopt(&mut self, replay: &Replay) -> Result<()> {
        if replay.discarded_tail() != 0 {
            self.file.set_len(replay.end)?;
            self.file.sync_all()?;
        }
        self.file.seek(SeekFrom::Start(replay.end))?;
        self.end = replay.end;
        Ok(())
    }

    pub(crate) fn end(&self) -> u64 {
        self.end
    }

    /// Find the durable commit frame carrying `sequence`.
    ///
    /// Commit sequences are dense and ascending across user transactions, so
    /// the scan stops once a later commit is seen. Relocation frames do not
    /// carry a commit sequence and are skipped. Returns `None` when no complete
    /// commit with that sequence exists (for example a cursor ahead of the
    /// durable head or a frame lost to tail truncation).
    pub(crate) fn find_commit(&mut self, sequence: u64) -> Result<Option<Entry>> {
        let file_len = self.file.metadata()?.len();
        let mut offset = WAL_HEADER_BYTES;
        loop {
            let frame = match read_frame(
                &mut self.file,
                RECORD_MAGIC,
                offset,
                file_len,
                MAX_WAL_PAYLOAD,
                "journal",
            )? {
                FrameState::Complete(frame) => frame,
                FrameState::End | FrameState::Torn => break,
            };
            let entry = Entry::decode(&frame.bytes)?;
            if let Operation::Commit { sequence: found, .. } = &entry.operation {
                if *found == sequence {
                    return Ok(Some(entry));
                }
                if *found > sequence {
                    return Ok(None);
                }
            }
            offset = frame.end;
        }
        Ok(None)
    }

    pub(crate) fn append_and_sync(&mut self, entry: &Entry) -> Result<()> {
        let bytes = entry.encode()?;
        if bytes.len() > MAX_WAL_PAYLOAD {
            return Err(Error::limit("journal frame exceeds size limit"));
        }
        self.file.seek(SeekFrom::Start(self.end))?;
        write_frame(&mut self.file, RECORD_MAGIC, &bytes)?;
        self.file.sync_data()?;
        self.end += bytes.len() as u64 + FRAME_OVERHEAD;
        Ok(())
    }
}
