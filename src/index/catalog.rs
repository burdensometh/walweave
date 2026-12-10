use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use crate::codec::{
    number_from_filename, open_new, read_frame, require_frame, sync_dir, write_frame, Decoder,
    Encoder, Frame, FrameState,
};
use crate::wal::WAL_HEADER_BYTES;
use crate::{Error, Result};

use super::{levels, Index, Row};

const CATALOG_FILE: &str = "CURRENT";
const STAGING_FILE: &str = "CURRENT.pending";
const CATALOG_MAGIC: [u8; 4] = *b"WWC1";
const RUN_SUFFIX: &str = ".sst";
const MAX_RUNS: usize = 4096;
const MAX_CATALOG: usize = 48 + 24 * MAX_RUNS;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RunInfo {
    pub id: u64,
    pub rows: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct Catalog {
    pub(crate) generation: u64,
    pub(crate) sequence: u64,
    pub(crate) txid: u64,
    pub(crate) wal_offset: u64,
    pub(crate) runs: Vec<RunInfo>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            generation: 0,
            sequence: 0,
            txid: 0,
            wal_offset: WAL_HEADER_BYTES,
            runs: Vec::new(),
        }
    }
}

impl Catalog {
    fn encode(&self) -> Vec<u8> {
        let mut data = Encoder::new(40 + 24 * self.runs.len());
        data.u64(self.generation);
        data.u64(self.sequence);
        data.u64(self.txid);
        data.u64(self.wal_offset);
        data.u32(self.runs.len() as u32);
        for run in &self.runs {
            data.u64(run.id);
            data.u64(run.rows);
            data.u64(run.bytes);
        }
        data.finish()
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut data = Decoder::new(bytes, "index catalog");
        let generation = data.u64()?;
        let sequence = data.u64()?;
        let txid = data.u64()?;
        let wal_offset = data.u64()?;
        let count = data.u32()? as usize;
        if count > MAX_RUNS || sequence > txid || wal_offset < WAL_HEADER_BYTES {
            return Err(Error::corrupt("catalog watermarks"));
        }
        if txid == 0 && wal_offset != WAL_HEADER_BYTES {
            return Err(Error::corrupt("catalog claims bytes for an empty journal"));
        }
        let mut runs = Vec::with_capacity(count);
        let mut previous = 0;
        for _ in 0..count {
            let id = data.u64()?;
            let rows = data.u64()?;
            let bytes = data.u64()?;
            if id <= previous || rows == 0 || bytes < levels::HEADER_BYTES {
                return Err(Error::corrupt("catalog run ordering or extent"));
            }
            runs.push(RunInfo { id, rows, bytes });
            previous = id;
        }
        data.done()?;
        if generation == 0 && (sequence != 0 || txid != 0 || count != 0) {
            return Err(Error::corrupt("initial catalog carries committed state"));
        }
        Ok(Self { generation, sequence, txid, wal_offset, runs })
    }

    pub(crate) fn open_bytes(bytes: &[u8]) -> Result<Self> {
        let frame = require_frame_bytes(bytes, CATALOG_MAGIC, MAX_CATALOG, "catalog")?;
        if frame.end != bytes.len() as u64 {
            return Err(Error::corrupt("catalog has trailing bytes"));
        }
        Self::decode(&frame.bytes)
    }
}

fn require_frame_bytes(bytes: &[u8], magic: [u8; 4], max: usize, label: &str) -> Result<Frame> {
    let mut input = std::io::Cursor::new(bytes);
    match read_frame(&mut input, magic, 0, bytes.len() as u64, max, label)? {
        FrameState::Complete(frame) => Ok(frame),
        _ => Err(Error::corrupt(format!("{label} is missing or truncated"))),
    }
}

pub(crate) struct Staged {
    catalog: Catalog,
}

pub(crate) struct DiskIndex {
    directory: PathBuf,
    next_run: u64,
    catalog: Catalog,
}

impl DiskIndex {
    /// Load every catalogued run through an already-open descriptor. The
    /// catalog is the caller's captured copy, not a re-read of disk.
    pub(crate) fn load_from(sequence: u64, files: &[(RunInfo, File)]) -> Result<Index> {
        let mut index = Index::seeded(sequence);
        for (info, file) in files {
            levels::read_held(*info, file, |row| index.restore(row))?;
        }
        Ok(index)
    }

    pub(crate) fn open(directory: PathBuf) -> Result<(Self, bool)> {
        fs::create_dir_all(&directory)?;
        Self::at_path(directory)
    }

    pub(crate) fn open_existing(directory: PathBuf) -> Result<Self> {
        let (disk, present) = Self::at_path(directory)?;
        if !present {
            return Err(Error::corrupt("index catalog is missing"));
        }
        Ok(disk)
    }

    fn at_path(directory: PathBuf) -> Result<(Self, bool)> {
        let current = directory.join(CATALOG_FILE);
        let mut present = true;
        let catalog = match File::open(&current) {
            Ok(mut file) => {
                let len = file.metadata()?.len();
                let frame = require_frame(&mut file, CATALOG_MAGIC, 0, len, MAX_CATALOG, "catalog")?;
                if frame.end != len {
                    return Err(Error::corrupt("catalog has trailing bytes"));
                }
                Catalog::decode(&frame.bytes)?
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                present = false;
                Catalog::default()
            }
            Err(error) => return Err(error.into()),
        };
        let existing = Self::run_ids(&directory)?;
        if !present && !existing.is_empty() {
            return Err(Error::corrupt("catalog missing while index runs exist"));
        }
        let next_run = existing
            .last()
            .copied()
            .unwrap_or(0)
            .max(catalog.runs.last().map_or(0, |metadata| metadata.id))
            .checked_add(1)
            .ok_or_else(|| Error::limit("run identifier exhausted"))?;
        Ok((Self { directory, next_run, catalog }, present))
    }

    fn run_ids(path: &Path) -> Result<Vec<u64>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|name| number_from_filename(name, RUN_SUFFIX)) else {
                continue;
            };
            if !entry.file_type()?.is_file() {
                return Err(Error::corrupt(format!("index run {id} is not a regular file")));
            }
            ids.push(id);
        }
        ids.sort_unstable();
        Ok(ids)
    }

    fn run_path(&self, id: u64) -> PathBuf {
        self.directory.join(format!("{id:020}{RUN_SUFFIX}"))
    }

    pub(crate) fn load(&self) -> Result<Index> {
        let mut index = Index::seeded(self.catalog.sequence);
        self.visit(|_, row| index.restore(row))?;
        Ok(index)
    }

    pub(crate) fn visit(&self, mut visit: impl FnMut(RunInfo, Row) -> Result<()>) -> Result<()> {
        for &run in &self.catalog.runs {
            levels::read(&self.run_path(run.id), run, |row| visit(run, row))?;
        }
        Ok(())
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub(crate) fn must_merge(&self) -> bool {
        self.catalog.runs.len() >= MAX_RUNS
    }

    pub(crate) fn initialize(&mut self) -> Result<()> {
        let initial = Staged { catalog: Catalog::default() };
        self.stage_catalog(&initial.catalog)?;
        self.publish(initial)
    }

    fn stage_catalog(&self, catalog: &Catalog) -> Result<()> {
        let path = self.directory.join(STAGING_FILE);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = open_new(&path)?;
        write_frame(&mut file, CATALOG_MAGIC, &catalog.encode())?;
        file.sync_all()?;
        Ok(())
    }

    pub(crate) fn stage(
        &mut self,
        sequence: u64,
        txid: u64,
        wal_offset: u64,
        merge: bool,
        rows: impl Iterator<Item = Row>,
    ) -> Result<Staged> {
        let mut runs = if merge { Vec::new() } else { self.catalog.runs.clone() };
        let mut rows = rows.peekable();
        if rows.peek().is_some() {
            if runs.len() >= MAX_RUNS {
                return Err(Error::limit("catalog run limit requires compaction"));
            }
            let id = self.next_run;
            self.next_run = id.checked_add(1).ok_or_else(|| Error::limit("run identifier exhausted"))?;
            let info = levels::write(&self.run_path(id), id, rows)?;
            sync_dir(&self.directory)?;
            runs.push(info);
        }
        let generation = self
            .catalog
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::limit("catalog generation exhausted"))?;
        let catalog = Catalog { generation, sequence, txid, wal_offset, runs };
        self.stage_catalog(&catalog)?;
        Ok(Staged { catalog })
    }

    pub(crate) fn publish(&mut self, staged: Staged) -> Result<()> {
        fs::rename(self.directory.join(STAGING_FILE), self.directory.join(CATALOG_FILE))?;
        sync_dir(&self.directory)?;
        self.catalog = staged.catalog;
        Ok(())
    }

    pub(crate) fn remove_unlisted(&self) -> Result<usize> {
        let ids = self.unlisted_runs()?;
        for id in &ids {
            fs::remove_file(self.run_path(*id))?;
        }
        if !ids.is_empty() {
            sync_dir(&self.directory)?;
        }
        Ok(ids.len())
    }

    pub(crate) fn unlisted_runs(&self) -> Result<Vec<u64>> {
        Ok(Self::run_ids(&self.directory)?
            .into_iter()
            .filter(|id| self.catalog.runs.binary_search_by_key(id, |run| run.id).is_err())
            .collect())
    }
}
