use std::io::Write;

use crate::index::RunInfo;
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AuditOutput {
    #[default]
    Text,
    Tsv,
}

impl AuditOutput {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "text" => Ok(Self::Text),
            "tsv" => Ok(Self::Tsv),
            _ => Err(Error::invalid("audit output must be text or tsv")),
        }
    }
}

/// Render one audit report. Both the offline command and the live `AUDIT`
/// command use this so their formats cannot drift apart.
pub fn render_audit(report: &AuditReport, output: AuditOutput, destination: &mut impl Write) -> std::io::Result<()> {
    match output {
        AuditOutput::Text => write_text(destination, report),
        AuditOutput::Tsv => write_tsv(destination, report),
    }
}

fn write_text(output: &mut impl Write, audit: &AuditReport) -> std::io::Result<()> {
    writeln!(
        output,
        "Catalog generation {} covers sequence {} through byte {}",
        audit.catalog_generation, audit.checkpoint_sequence, audit.checkpoint_offset
    )?;
    writeln!(
        output,
        "Journal has {} complete transactions ({} after checkpoint), {} bytes, {} incomplete tail bytes",
        audit.historical_transactions, audit.uncheckpointed_transactions, audit.journal_bytes,
        audit.incomplete_tail_bytes,
    )?;
    writeln!(
        output,
        "Sequence {} has {} retained index versions, {} current values and {} historical values",
        audit.sequence, audit.retained_versions, audit.live_values, audit.retained_values
    )?;
    writeln!(output, "Value files occupy {} bytes", audit.allocated_value_bytes)?;
    for run in &audit.index_runs {
        writeln!(output, "Run {}: {} rows, {} bytes", run.id, run.rows, run.bytes)?;
    }
    for run in &audit.unlisted_runs {
        writeln!(output, "Unlisted run {run}")?;
    }
    if audit.pending_catalog_exists {
        writeln!(output, "Catalog staging file is present")?;
    }
    for frame in &audit.journal_frames {
        text_frame(output, frame)?;
    }
    for file in &audit.segments {
        text_segment(output, file)?;
    }
    for finding in &audit.findings {
        let location = finding.segment.map_or("journal".into(), |id| format!("segment {id}"));
        writeln!(output, "{} at {location} byte {}: {}", finding.kind.name(), finding.offset, finding.detail)?;
    }
    writeln!(output, "{} integrity findings, {} findings omitted", audit.invalid_findings, audit.omitted_findings)
}

fn text_frame(output: &mut impl Write, frame: &JournalFrame) -> std::io::Result<()> {
    let operation = match frame.sequence {
        Some(sequence) => format!("commit {sequence}"),
        None => "relocation".into(),
    };
    writeln!(
        output,
        "Transaction {}: {operation}, bytes {}..{}, {} records, checkpointed={}",
        frame.txid, frame.start, frame.end, frame.records, frame.checkpointed,
    )
}

fn text_segment(output: &mut impl Write, file: &SegmentAudit) -> std::io::Result<()> {
    writeln!(
        output,
        concat!(
            "Segment {}: {} bytes, {} current records, {} historical records, ",
            "{} unindexed records ({} bytes), scanned to {}, complete={}"
        ),
        file.segment, file.file_bytes, file.active_records, file.retained_records,
        file.unindexed_records, file.unindexed_record_bytes, file.scanned_to, file.complete,
    )
}

fn write_tsv(output: &mut impl Write, audit: &AuditReport) -> std::io::Result<()> {
    writeln!(output, "walweave-audit\t1")?;
    let stats = [
        ("catalog-generation", audit.catalog_generation),
        ("checkpoint-sequence", audit.checkpoint_sequence),
        ("checkpoint-offset", audit.checkpoint_offset),
        ("sequence", audit.sequence),
        ("last-txid", audit.last_txid),
        ("journal-bytes", audit.journal_bytes),
        ("tail-bytes", audit.incomplete_tail_bytes),
        ("journal-frames", audit.historical_transactions),
        ("replayed-transactions", audit.uncheckpointed_transactions),
        ("retained-versions", audit.retained_versions as u64),
        ("current-values", audit.live_values as u64),
        ("retained-values", audit.retained_values as u64),
        ("allocated-value-bytes", audit.allocated_value_bytes),
        ("pending-catalog", u64::from(u8::from(audit.pending_catalog_exists))),
        ("invalid-findings", audit.invalid_findings as u64),
        ("omitted-findings", audit.omitted_findings as u64),
    ];
    for (key, value) in stats {
        writeln!(output, "stat\t{key}\t{value}")?;
    }
    for run in &audit.index_runs {
        writeln!(output, "run\t{}\t{}\t{}", run.id, run.rows, run.bytes)?;
    }
    for id in &audit.unlisted_runs {
        writeln!(output, "unlisted-run\t{id}")?;
    }
    for frame in &audit.journal_frames {
        let sequence = frame.sequence.map_or("-".to_string(), |value| value.to_string());
        writeln!(
            output,
            "transaction\t{}\t{}\t{}\t{sequence}\t{}\t{}",
            frame.txid, frame.start, frame.end, frame.records, u8::from(frame.checkpointed),
        )?;
    }
    for file in &audit.segments {
        writeln!(
            output,
            "segment\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            file.segment, file.file_bytes, file.active_records, file.retained_records,
            file.unindexed_records, file.unindexed_record_bytes, file.scanned_to, u8::from(file.complete),
        )?;
    }
    for finding in &audit.findings {
        tsv_finding(output, finding)?;
    }
    Ok(())
}

fn tsv_finding(output: &mut impl Write, finding: &AuditFinding) -> std::io::Result<()> {
    let segment = finding.segment.map_or("-".to_string(), |value| value.to_string());
    let message = finding.detail.replace(['\t', '\r', '\n'], " ");
    writeln!(output, "finding\t{}\t{segment}\t{}\t{message}", finding.kind.name(), finding.offset)
}
