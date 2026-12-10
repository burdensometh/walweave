mod capture;
mod journal;
mod physical;
mod report;
mod trace;

pub use report::{
    render_audit, AuditFinding, AuditOptions, AuditOutput, AuditReport, FindingKind, JournalFrame, SegmentAudit,
};
pub use trace::{trace_key, KeyTrace, ReferenceState, TraceRow, VersionSource};

use std::fs::{self, File, OpenOptions};
use std::path::Path;

use crate::index::DiskIndex;
use crate::{Error, Result};

use capture::Captured;
pub(crate) use capture::take as capture_store;
use report::Findings;

pub fn audit_store(path: impl AsRef<Path>, options: AuditOptions) -> Result<AuditReport> {
    options.validate()?;
    let root = fs::canonicalize(path)?;
    let lock = acquire_reader_lock(&root)?;
    let captured = capture::take(&root)?;
    let report = audit_captured(&captured, options)?;
    drop(lock);
    Ok(report)
}

/// Audit the state captured in `captured`. Replay is bounded by the length
/// recorded at capture time, and every read uses held descriptors, so a writer
/// may append, rotate, publish and clean behind this call.
pub(crate) fn audit_captured(captured: &Captured, options: AuditOptions) -> Result<AuditReport> {
    options.validate()?;
    let mut index = DiskIndex::load_from(captured.catalog.sequence, &captured.runs)?;
    let mut findings = Findings::new(options.max_findings);
    let timeline = journal::inspect(
        &mut captured.journal_clone()?,
        captured.journal_len,
        &captured.catalog,
        &mut index,
        options,
        &mut findings,
    )?;
    let survey = physical::survey(&index, captured, &mut findings)?;

    let catalog = &captured.catalog;
    Ok(AuditReport {
        catalog_generation: catalog.generation,
        checkpoint_sequence: catalog.sequence,
        checkpoint_offset: catalog.wal_offset,
        last_txid: timeline.last_txid,
        journal_bytes: captured.journal_len,
        uncheckpointed_transactions: timeline.uncheckpointed,
        incomplete_tail_bytes: timeline.incomplete_tail,
        sequence: index.sequence(),
        retained_versions: index.stats().versions,
        live_values: survey.live_values,
        retained_values: survey.retained_values,
        index_runs: catalog.runs.clone(),
        unlisted_runs: captured.unlisted_runs.clone(),
        pending_catalog_exists: captured.pending_catalog_exists,
        allocated_value_bytes: captured.value_bytes,
        journal_frames: timeline.frames,
        historical_transactions: timeline.total,
        segments: survey.segments,
        findings: findings.entries,
        omitted_findings: findings.omitted,
        invalid_findings: findings.invalid,
    })
}

fn acquire_reader_lock(root: &Path) -> Result<File> {
    let lock_path = root.join("LOCK");
    let lock = OpenOptions::new().read(true).open(lock_path)?;
    lock.try_lock_shared().map_err(|error| Error::Busy(format!("offline audit needs an idle store: {error}")))?;
    Ok(lock)
}
