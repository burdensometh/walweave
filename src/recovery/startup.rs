use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

use crate::codec::{durable_directory, sync_dir};
use crate::index::{DiskIndex, Index};
use crate::snapshot::{check_sequences, Points};
use crate::value::Segments;
use crate::wal::{Journal, Replay};
use crate::{Error, Result};

pub(super) struct Loaded {
    pub(super) root: PathBuf,
    pub(super) lock: File,
    pub(super) disk: DiskIndex,
    pub(super) index: Index,
    pub(super) journal: Journal,
    pub(super) segments: Segments,
    pub(super) points: Points,
    pub(super) saved_points: Vec<(Vec<u8>, u64)>,
    pub(super) replay: Replay,
}

impl Loaded {
    pub(super) fn open(path: &Path, target: u64) -> Result<Self> {
        let root = durable_directory(path)?;
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(root.join("LOCK"))?;
        lock.try_lock().map_err(|error| Error::Busy(format!("store directory lock: {error}")))?;

        let (mut disk, catalog_exists) = DiskIndex::open(root.join("index"))?;
        let segments = Segments::open(root.join("values"), target)?;
        let (points, saved_points) = Points::open(&root)?;
        let mut journal = Journal::open(&root.join("journal.wal"), !catalog_exists)?;
        let mut index = disk.load()?;
        let replay = journal.replay(disk.catalog().wal_offset, disk.catalog().txid, |entry| {
            index.apply(entry.operation)
        })?;
        if !catalog_exists {
            if replay.records != 0 || replay.discarded_tail() != 0 || !segments.list()?.is_empty() {
                return Err(Error::corrupt("catalog missing from a store with value or journal data"));
            }
            disk.initialize()?;
            sync_dir(&root)?;
        }
        check_sequences(&saved_points, index.sequence())?;
        inspect_index(&index, segments.directory())?;
        journal.adopt(&replay)?;
        Ok(Self { root, lock, disk, index, journal, segments, points, saved_points, replay })
    }
}

pub(super) fn inspect_index(index: &Index, directory: &Path) -> Result<(usize, u64)> {
    let mut addresses = BTreeSet::new();
    let mut references = 0;
    let mut logical_bytes = 0;
    for row in index.rows() {
        let Some(reference) = row.version.reference else {
            continue;
        };
        if !addresses.insert((reference.segment, reference.offset)) {
            return Err(Error::corrupt(format!(
                "two owners for segment {} byte {}",
                reference.segment, reference.offset
            )));
        }
        Segments::read_at(directory, reference, &row.key, row.version.sequence)?;
        references += 1;
        logical_bytes += u64::from(reference.size);
    }
    Ok((references, logical_bytes))
}
