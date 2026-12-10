use std::fs;
use std::path::Path;

use crate::index::{DiskIndex, RunInfo};
use crate::value::Segments;
use crate::{Error, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuditOptions {
    pub max_findings: usize,
    pub journal_frames: usize,
}

impl Default for AuditOptions {
    fn default() -> Self {
        Self {
            max_findings: 100,
            journal_frames: 0,
        }
    }
}

impl AuditOptions {
    pub(super) fn validate(self) -> Result<()> {
        if self.max_findings > 20_000 {
            return Err(Error::invalid("audit supports at most 20000 displayed findings"));
        }
        if self.journal_frames > 4096 {
            return Err(Error::invalid("audit supports at most 4096 displayed journal frames"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuditReport {
    pub catalog_generation: u64,
    pub checkpoint_sequence: u64,
    pub checkpoint_offset: u64,
    pub last_txid: u64,
    pub journal_bytes: u64,
    pub uncheckpointed_transactions: u64,
    pub incomplete_tail_bytes: u64,
    pub sequence: u64,
    pub retained_versions: usize,
    pub live_values: usize,
    pub retained_values: usize,
    pub index_runs: Vec<RunInfo>,
    pub unlisted_runs: Vec<u64>,
    pub pending_catalog_exists: bool,
    pub allocated_value_bytes: u64,
    /// Payload bytes actually present in frame headers, including index
    /// references and frames whose bytes are otherwise unindexed.
    pub physical_value_bytes: u64,
    pub journal_frames: Vec<JournalFrame>,
    pub historical_transactions: u64,
    pub segments: Vec<SegmentAudit>,
    pub findings: Vec<AuditFinding>,
    pub omitted_findings: usize,
    pub invalid_findings: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FindingKind {
    IncompleteJournalTail,
    InvalidSegment,
    IncompleteSegmentTail,
    MissingReference,
    WrongReferenceOwner,
    AliasedReference,
}

impl FindingKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::IncompleteJournalTail => "incomplete-journal-tail",
            Self::InvalidSegment => "invalid-segment",
            Self::IncompleteSegmentTail => "incomplete-segment-tail",
            Self::MissingReference => "missing-reference",
            Self::WrongReferenceOwner => "wrong-reference-owner",
            Self::AliasedReference => "aliased-reference",
        }
    }

    fn invalid(self) -> bool {
        match self {
            Self::IncompleteJournalTail | Self::IncompleteSegmentTail => false,
            _ => true,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuditFinding {
    pub kind: FindingKind,
    pub segment: Option<u64>,
    pub offset: u64,
    pub detail: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalFrame {
    pub txid: u64,
    pub start: u64,
    pub end: u64,
    pub sequence: Option<u64>,
    pub records: usize,
    pub checkpointed: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SegmentAudit {
    pub segment: u64,
    pub file_bytes: u64,
    pub active_records: usize,
    pub retained_records: usize,
    pub unindexed_records: usize,
    pub unindexed_record_bytes: u64,
    pub referenced_record_bytes: u64,
    pub referenced_payload_bytes: u64,
    pub scanned_to: u64,
    pub complete: bool,
}

pub(super) struct Findings {
    limit: usize,
    pub(super) entries: Vec<AuditFinding>,
    pub(super) omitted: usize,
    pub(super) invalid: usize,
}

impl Findings {
    pub(super) fn new(limit: usize) -> Self {
        Self { limit, entries: Vec::new(), omitted: 0, invalid: 0 }
    }

    pub(super) fn push(&mut self, kind: FindingKind, segment: Option<u64>, offset: u64, detail: impl FnOnce() -> String) {
        if kind.invalid() {
            self.invalid += 1;
        }
        if self.entries.len() < self.limit {
            self.entries.push(AuditFinding { kind, segment, offset, detail: detail() });
        } else {
            self.omitted += 1;
        }
    }
}

pub(super) struct StoreFiles {
    pub(super) unlisted_runs: Vec<u64>,
    pub(super) pending_catalog_exists: bool,
    pub(super) value_bytes: u64,
}

impl StoreFiles {
    pub(super) fn collect(root: &Path, disk: &DiskIndex, values: &Segments) -> Result<Self> {
        let pending = root.join("index").join("CURRENT.pending");
        let pending_catalog_exists = match fs::symlink_metadata(pending) {
            Ok(_) => true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
            Err(error) => return Err(error.into()),
        };
        let value_bytes = values.list()?.iter().map(|segment| segment.bytes).sum();
        Ok(Self {
            unlisted_runs: disk.unlisted_runs()?,
            pending_catalog_exists,
            value_bytes,
        })
    }
}
