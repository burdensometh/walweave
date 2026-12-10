mod journal;
mod physical;
mod report;
mod trace;

pub use report::{AuditFinding, AuditOptions, AuditReport, FindingKind, JournalFrame, SegmentAudit};
pub use trace::{trace_key, KeyTrace, ReferenceState, TraceRow, VersionSource};

use std::fs::{self, File, OpenOptions};
use std::path::Path;

use crate::index::DiskIndex;
use crate::value::Segments;
use crate::wal::Journal;
use crate::{Error, Result};

use report::{Findings, StoreFiles};

pub fn audit_store(path: impl AsRef<Path>, options: AuditOptions) -> Result<AuditReport> {
    options.validate()?;
    let root = fs::canonicalize(path)?;
    let lock = acquire_reader_lock(&root)?;
    let disk = DiskIndex::open_existing(root.join("index"))?;
    let mut journal = Journal::open_read_only(&root.join("journal.wal"))?;
    let segments = Segments::open_existing(root.join("values"))?;
    let mut findings = Findings::new(options.max_findings);
    let catalog = disk.catalog();
    let journal_report = journal::inspect(&mut journal, catalog, options, &mut findings)?;
    let mut index = disk.load()?;
    let replay = journal.replay(catalog.wal_offset, catalog.txid, |entry| {
        index.apply(entry.operation)
    })?;
    let survey = physical::survey(&index, &segments, &mut findings)?;
    let inventory = StoreFiles::collect(&root, &disk, &segments)?;
    let result = AuditReport {
        catalog_generation: catalog.generation,
        checkpoint_sequence: catalog.sequence,
        checkpoint_offset: catalog.wal_offset,
        last_txid: replay.last_txid,
        journal_bytes: replay.file_len,
        uncheckpointed_transactions: replay.records,
        incomplete_tail_bytes: replay.discarded_tail(),
        sequence: index.sequence(),
        retained_versions: index.stats().versions,
        live_values: survey.live_values,
        retained_values: survey.retained_values,
        index_runs: catalog.runs.clone(),
        unlisted_runs: inventory.unlisted_runs,
        pending_catalog_exists: inventory.pending_catalog_exists,
        allocated_value_bytes: inventory.value_bytes,
        physical_value_bytes: survey.physical_value_bytes,
        journal_frames: journal_report.frames,
        historical_transactions: journal_report.total,
        segments: survey.segments,
        findings: findings.entries,
        omitted_findings: findings.omitted,
        invalid_findings: findings.invalid,
    };
    drop(lock);
    Ok(result)
}

fn acquire_reader_lock(root: &Path) -> Result<File> {
    let lock_path = root.join("LOCK");
    let lock = OpenOptions::new().read(true).open(lock_path)?;
    lock.try_lock_shared().map_err(|error| Error::Busy(format!("offline audit needs an idle store: {error}")))?;
    Ok(lock)
}
