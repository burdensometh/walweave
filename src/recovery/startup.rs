use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::codec::{durable_directory, sync_dir};
use crate::index::{Catalog, DiskIndex, Index, Row};
use crate::value::Segments;
use crate::wal::{Journal, Replay};
use crate::{Error, Result};

const CURRENT_CATALOG: &str = "CURRENT";
const PREVIOUS_CATALOG: &str = "CURRENT.prev";
const QUARANTINE_DIR: &str = "quarantine";

/// Outcome of an automatic previous-generation catalog recovery during open.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecoveryReport {
    /// True when the current catalog was damaged and recovery repaired the store.
    pub recovered: bool,
    /// Generation of the retained previous-generation catalog that was proven complete.
    pub previous_generation: u64,
    /// Generation now recorded by the repaired `CURRENT`.
    pub catalog_generation: u64,
    /// Journal transactions replayed to catch the previous generation up to the end.
    pub replayed_records: u64,
    /// Index sequence reached after replay and repair.
    pub sequence: u64,
    /// Where the damaged `CURRENT` frame was preserved as evidence, if any.
    pub quarantined_catalog: Option<PathBuf>,
    /// Human-readable summary of the recovery decision.
    pub detail: String,
}

impl RecoveryReport {
    pub(crate) fn healthy(generation: u64, sequence: u64) -> Self {
        Self {
            recovered: false,
            previous_generation: generation,
            catalog_generation: generation,
            replayed_records: 0,
            sequence,
            quarantined_catalog: None,
            detail: "current catalog is intact; no recovery was needed".into(),
        }
    }
}

pub(super) struct Loaded {
    pub(super) root: PathBuf,
    pub(super) lock: File,
    pub(super) disk: DiskIndex,
    pub(super) index: Index,
    pub(super) journal: Journal,
    pub(super) segments: Segments,
    pub(super) replay: Replay,
    pub(super) recovery: Option<RecoveryReport>,
}

impl Loaded {
    pub(super) fn open(path: &Path, target: u64) -> Result<Self> {
        let root = durable_directory(path)?;
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(root.join("LOCK"))?;
        lock.try_lock().map_err(|error| Error::Busy(format!("store directory lock: {error}")))?;

        let index_dir = root.join("index");
        let values_dir = root.join("values");
        let journal_path = root.join("journal.wal");
        fs::create_dir_all(&index_dir)?;
        let segments = Segments::open(values_dir.clone(), target)?;

        match DiskIndex::open(index_dir.clone()) {
            Ok((mut disk, catalog_exists)) => {
                let mut journal = Journal::open(&journal_path, !catalog_exists)?;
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
                inspect_index(&index, &values_dir)?;
                journal.adopt(&replay)?;
                Ok(Self { root, lock, disk, index, journal, segments, replay, recovery: None })
            }
            Err(current_error) => {
                recover_previous(root, lock, index_dir, values_dir, journal_path, segments, current_error)
            }
        }
    }
}

/// Recover a store whose latest `index/CURRENT` cannot be read.
///
/// The retained `index/CURRENT.prev` catalog is treated as the candidate previous
/// generation. It is accepted only after its runs load, every referenced physical
/// value verifies, and the journal replays contiguously from its watermark to the
/// end. All of that is tried read-only first; only a proven candidate is allowed to
/// repair the catalog. Any failure returns `Error::Corrupt` without mutating the
/// damaged scene.
fn recover_previous(
    root: PathBuf,
    lock: File,
    index_dir: PathBuf,
    values_dir: PathBuf,
    journal_path: PathBuf,
    segments: Segments,
    current_error: Error,
) -> Result<Loaded> {
    let previous_path = index_dir.join(PREVIOUS_CATALOG);
    let previous = match DiskIndex::read_catalog(&previous_path, "previous index catalog") {
        Ok(catalog) => catalog,
        Err(previous_error) => {
            return Err(Error::corrupt(format!(
                "refusing to start: latest index catalog is unusable ({current_error}); \
                 the retained previous-generation catalog at {} is also unavailable ({previous_error}); \
                 the on-disk scene was left untouched",
                previous_path.display()
            )));
        }
    };
    let previous_generation = previous.generation;

    // Read-only proof that the previous generation is complete and that every
    // confirmed write after its checkpoint can be caught up from the journal.
    if let Err(error) = prove_previous(&index_dir, &values_dir, &journal_path, &previous) {
        return Err(Error::corrupt(format!(
            "refusing to start: latest index catalog is unusable ({current_error}); \
             the previous-generation catalog at {} (generation {previous_generation}) cannot be proven complete \
             and cannot catch up all confirmed writes: {error}; the on-disk scene was left untouched",
            previous_path.display()
        )));
    }

    // The candidate is proven. Preserve the damaged CURRENT bytes as evidence
    // before the repaired catalog atomically replaces them.
    let quarantined = quarantine_catalog(&index_dir, CURRENT_CATALOG)?;

    // Run the canonical open pipeline against the proven previous generation.
    let mut disk = DiskIndex::for_catalog(index_dir.clone(), previous)?;
    let mut journal = Journal::open(&journal_path, false)?;
    let mut index = disk.load()?;
    let replay = journal.replay(disk.catalog().wal_offset, disk.catalog().txid, |entry| {
        index.apply(entry.operation)
    })?;
    inspect_index(&index, &values_dir)?;
    journal.adopt(&replay)?;

    let sequence = index.sequence();
    let replayed_records = replay.records;
    let wal_offset = journal.end();
    let txid = replay.last_txid;
    let catch_up: Vec<Row> = index.dirty_rows().collect();

    // Publish the repaired generation: the proven previous runs plus one delta
    // run carrying exactly the rows reconstructed from later journal transactions
    // (later overwrites and deletes included). With nothing to catch up, simply
    // reinstall the validated previous catalog.
    let catalog_generation = if catch_up.is_empty() {
        disk.reinstall(disk.catalog().clone())?;
        disk.remove_unlisted()?;
        disk.catalog().generation
    } else {
        let staged = disk.stage(sequence, txid, wal_offset, false, catch_up.into_iter())?;
        let generation = staged.catalog.generation;
        disk.publish(staged)?;
        index.clear_dirty();
        disk.remove_unlisted()?;
        generation
    };

    let report = RecoveryReport {
        recovered: true,
        previous_generation,
        catalog_generation,
        replayed_records,
        sequence,
        quarantined_catalog: quarantined,
        detail: format!(
            "latest catalog was unusable ({current_error}); recovered from generation {previous_generation}, \
             replayed {replayed_records} journal transaction(s) to sequence {sequence} and published generation {catalog_generation}"
        ),
    };

    Ok(Loaded { root, lock, disk, index, journal, segments, replay, recovery: Some(report) })
}

/// Read-only verification of a candidate previous-generation catalog: every
/// listed run must load, the journal must replay contiguously from the catalog
/// watermark, and every referenced physical value must verify.
fn prove_previous(
    index_dir: &Path,
    values_dir: &Path,
    journal_path: &Path,
    catalog: &Catalog,
) -> Result<u64> {
    let trial_disk = DiskIndex::for_catalog(index_dir.to_path_buf(), catalog.clone())?;
    let mut trial_index = trial_disk.load()?;
    let mut trial_journal = Journal::open_read_only(journal_path)?;
    let replay = trial_journal.replay(
        trial_disk.catalog().wal_offset,
        trial_disk.catalog().txid,
        |entry| trial_index.apply(entry.operation),
    )?;
    inspect_index(&trial_index, values_dir)?;
    Ok(replay.records)
}

/// Copy (preferring a hard link) the damaged current catalog into the quarantine
/// directory so the scene remains available for inspection after repair.
fn quarantine_catalog(index_dir: &Path, current_name: &str) -> Result<Option<PathBuf>> {
    let current = index_dir.join(current_name);
    if File::open(&current).is_err() {
        return Ok(None);
    }
    let directory = index_dir.join(QUARANTINE_DIR);
    fs::create_dir_all(&directory)?;
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0);
    let mut destination = directory.join(format!("{current_name}.corrupt-{millis}"));
    let mut suffix = 0u32;
    while destination.exists() {
        suffix += 1;
        destination = directory.join(format!("{current_name}.corrupt-{millis}.{suffix}"));
    }
    match fs::hard_link(&current, &destination) {
        Ok(()) => {}
        Err(_) => {
            fs::copy(&current, &destination)?;
        }
    }
    sync_dir(&directory)?;
    Ok(Some(destination))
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
