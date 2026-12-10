mod archive;
mod audit;
mod control;
mod engine;
mod health;
mod maintenance;
mod startup;
mod writer;

use std::path::Path;

pub use archive::{backup_store, restore_store, ArchiveReport};
pub use audit::{audit_store, AuditFinding, AuditOptions, AuditReport, FindingKind, JournalFrame, SegmentAudit};
pub use audit::{trace_key, KeyTrace, ReferenceState, TraceRow, VersionSource};
pub use control::{Boundary, StopAt};
pub use engine::{CheckpointInfo, Engine, Options, StoreStats, VerifyReport};
pub use startup::RecoveryReport;

use crate::Result;

/// Explicitly open a store, performing the same automatic previous-generation
/// catalog recovery as [`Engine::open`].
///
/// When the latest catalog is intact this returns a report with `recovered = false`.
/// When the latest catalog is damaged but a complete previous generation plus the
/// full confirmed journal can be proven, the store is repaired and a report with
/// `recovered = true` is returned. If recovery is impossible the call returns
/// [`crate::Error::Corrupt`] and the on-disk scene is left untouched.
pub fn recover_store(path: impl AsRef<Path>) -> Result<RecoveryReport> {
    let engine = Engine::open(path, Options::default())?;
    if let Some(report) = engine.recovery_report() {
        Ok(report.clone())
    } else {
        let stats = engine.stats()?;
        Ok(RecoveryReport::healthy(stats.catalog_generation, stats.index.sequence))
    }
}

/// Alias for [`recover_store`], emphasizing catalog-generation rollback.
pub fn recover_catalog(path: impl AsRef<Path>) -> Result<RecoveryReport> {
    recover_store(path)
}
