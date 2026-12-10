use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use crate::codec::{number_from_filename, open_new, require_frame, sync_dir, write_frame, Decoder, Encoder};
use crate::wal::WAL_HEADER_BYTES;
use crate::{Error, Result};

use super::{levels, Index, Row};

const CATALOG_FILE: &str = "CURRENT";
const PREVIOUS_CATALOG_FILE: &str = "CURRENT.prev";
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
}

pub(crate) struct Staged {
    pub(crate) catalog: Catalog,
}

pub(crate) struct DiskIndex {
    directory: PathBuf,
    next_run: u64,
    catalog: Catalog,
}

impl DiskIndex {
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

    /// Build a disk index around an already decoded catalog (used when the current
    /// catalog is damaged and a retained previous generation is recovered).
    pub(crate) fn for_catalog(directory: PathBuf, catalog: Catalog) -> Result<Self> {
        let existing = Self::run_ids(&directory)?;
        let next_run = existing
            .last()
            .copied()
            .unwrap_or(0)
            .max(catalog.runs.last().map_or(0, |metadata| metadata.id))
            .checked_add(1)
            .ok_or_else(|| Error::limit("run identifier exhausted"))?;
        Ok(Self { directory, next_run, catalog })
    }

    /// Read and fully validate a catalog frame at an arbitrary path.
    pub(crate) fn read_catalog(path: &Path, label: &str) -> Result<Catalog> {
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(Error::corrupt(format!("{label} is missing")));
            }
            Err(error) => return Err(error.into()),
        };
        let len = file.metadata()?.len();
        let frame = require_frame(&mut file, CATALOG_MAGIC, 0, len, MAX_CATALOG, label)?;
        if frame.end != len {
            return Err(Error::corrupt(format!("{label} has trailing bytes")));
        }
        Catalog::decode(&frame.bytes)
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
        // Keep the generation currently being replaced as the proven previous
        // generation so a damaged newer CURRENT can be rolled back to it.
        self.preserve_previous()?;
        fs::rename(self.directory.join(STAGING_FILE), self.directory.join(CATALOG_FILE))?;
        sync_dir(&self.directory)?;
        self.catalog = staged.catalog;
        Ok(())
    }

    /// Reinstall an already validated catalog as CURRENT without adding a run.
    pub(crate) fn reinstall(&mut self, catalog: Catalog) -> Result<()> {
        self.stage_catalog(&catalog)?;
        self.publish(Staged { catalog })
    }

    fn preserve_previous(&self) -> Result<()> {
        let target = self.directory.join(PREVIOUS_CATALOG_FILE);
        let temporary = self.directory.join(format!("{PREVIOUS_CATALOG_FILE}.tmp"));
        match fs::remove_file(&temporary) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = open_new(&temporary)?;
        write_frame(&mut file, CATALOG_MAGIC, &self.catalog.encode())?;
        file.sync_all()?;
        fs::rename(&temporary, &target)?;
        sync_dir(&self.directory)?;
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
