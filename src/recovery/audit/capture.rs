use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::Path;

use crate::codec::number_from_filename;
use crate::index::{Catalog, RunInfo};
use crate::value::{Reference, SegmentInfo, Segments};
use crate::wal::Journal;
use crate::{Error, Result};

const RUN_SUFFIX: &str = ".sst";

/// Descriptors and metadata opened while the writer was held still.
///
/// Every read uses a held descriptor or a recorded length, so later appends,
/// rotations, catalog publications and segment deletions cannot change what
/// this value observes.
pub(crate) struct Captured {
    pub(crate) journal: Journal,
    pub(crate) journal_len: u64,
    pub(crate) catalog: Catalog,
    pub(crate) runs: Vec<(RunInfo, File)>,
    pub(crate) segments: Vec<SegmentInfo>,
    pub(crate) segment_files: BTreeMap<u64, File>,
    pub(crate) unlisted_runs: Vec<u64>,
    pub(crate) pending_catalog_exists: bool,
    pub(crate) value_bytes: u64,
}

impl Captured {
    pub(crate) fn journal_clone(&self) -> Result<Journal> {
        Journal::open_captured(self.journal.file().try_clone()?)
    }

    pub(crate) fn segment_len(&self, id: u64) -> Option<u64> {
        self.segments.iter().find(|segment| segment.id == id).map(|segment| segment.bytes)
    }

    pub(crate) fn walk_segment(
        &self,
        id: u64,
        mut visit: impl FnMut(u64, u64, Reference, &[u8], u64) -> Result<()>,
    ) -> Result<(u64, bool)> {
        let mut file = self
            .segment_files
            .get(&id)
            .ok_or_else(|| Error::corrupt(format!("segment {id} was not captured")))?
            .try_clone()?;
        let length = self
            .segment_len(id)
            .ok_or_else(|| Error::corrupt(format!("segment {id} has no recorded length")))?;
        Segments::walk_held(&mut file, id, length, &mut visit)
    }
}

/// Take one resolved read of the store root. The caller must guarantee no
/// writer can change the files while this runs: either the directory lock is
/// held shared (offline) or the engine's writer mutex is held.
pub(crate) fn take(root: &Path) -> Result<Captured> {
    let directory = root.join("values");
    let index_dir = root.join("index");
    let catalog_bytes = fs::read(index_dir.join("CURRENT")).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            Error::corrupt("index catalog is missing")
        } else {
            error.into()
        }
    })?;
    let catalog = Catalog::open_bytes(&catalog_bytes)?;

    let journal_file = File::open(root.join("journal.wal"))?;
    let journal_len = journal_file.metadata()?.len();
    let journal = Journal::open_captured(journal_file)?;

    let mut runs = Vec::with_capacity(catalog.runs.len());
    for run in &catalog.runs {
        let path = index_dir.join(format!("{0:020}{RUN_SUFFIX}", run.id));
        let file = File::open(&path).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::corrupt(format!("index run {} is missing", run.id))
            } else {
                error.into()
            }
        })?;
        runs.push((*run, file));
    }
    let mut listed = catalog.runs.iter().map(|run| run.id).collect::<Vec<_>>();
    listed.sort_unstable();
    let mut unlisted_runs = Vec::new();
    for entry in fs::read_dir(&index_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name.to_str().and_then(|name| number_from_filename(name, RUN_SUFFIX)) else {
            continue;
        };
        if !entry.file_type()?.is_file() {
            return Err(Error::corrupt(format!("index run {id} is not a regular file")));
        }
        if listed.binary_search(&id).is_err() {
            unlisted_runs.push(id);
        }
    }

    let segments = Segments::list_in(&directory)?;
    let mut segment_files = BTreeMap::new();
    for segment in &segments {
        segment_files.insert(segment.id, Segments::checked_file(&directory, segment.id)?);
    }
    let value_bytes = segments.iter().map(|segment| segment.bytes).sum();
    let pending_catalog_exists = match fs::symlink_metadata(index_dir.join("CURRENT.pending")) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error.into()),
    };

    Ok(Captured {
        journal,
        journal_len,
        catalog,
        runs,
        segments,
        segment_files,
        unlisted_runs,
        pending_catalog_exists,
        value_bytes,
    })
}
