use std::io::{self, BufWriter, Write};
use std::path::PathBuf;

use walweave::recovery::{
    audit_store, backup_store, recover_store, restore_store, ArchiveReport, AuditFinding,
    AuditOptions, AuditReport, JournalFrame, SegmentAudit,
};
use walweave::{Error, Result};

pub(super) enum Action {
    Audit {
        root: PathBuf,
        options: AuditOptions,
        output: Output,
    },
    Backup {
        root: PathBuf,
        archive: PathBuf,
    },
    Restore {
        archive: PathBuf,
        destination: PathBuf,
    },
    Recover {
        root: PathBuf,
    },
}

#[derive(Clone, Copy, Default)]
pub(super) enum Output {
    #[default]
    Text,
    Tsv,
}

impl Output {
    pub(super) fn parse(value: &str) -> Result<Self> {
        match value {
            "text" => Ok(Self::Text),
            "tsv" => Ok(Self::Tsv),
            _ => Err(Error::invalid("audit output must be text or tsv")),
        }
    }
}

pub(super) fn run(action: Action) -> Result<()> {
    let mut output = BufWriter::new(io::stdout().lock());
    match action {
        Action::Audit { root, options, output: format } => {
            let audit = audit_store(root, options)?;
            match format {
                Output::Text => write_text(&mut output, &audit)?,
                Output::Tsv => write_tsv(&mut output, &audit)?,
            }
            output.flush()?;
            if audit.invalid_findings > 0 {
                return Err(Error::corrupt(format!("audit found {} integrity issue(s)", audit.invalid_findings)));
            }
        }
        Action::Backup { root, archive } => {
            archive_status(&mut output, "BACKUP", backup_store(root, archive)?)?;
        }
        Action::Restore { archive, destination } => {
            archive_status(&mut output, "RESTORE", restore_store(archive, destination)?)?;
        }
        Action::Recover { root } => {
            let report = recover_store(root)?;
            if report.recovered {
                let quarantine = report
                    .quarantined_catalog
                    .as_ref()
                    .map(|path| path.display().to_string())
                    .unwrap_or_else(|| "-".into());
                writeln!(
                    output,
                    "OK RECOVER previous_generation={} catalog_generation={} replayed={} sequence={} quarantine={}",
                    report.previous_generation,
                    report.catalog_generation,
                    report.replayed_records,
                    report.sequence,
                    quarantine,
                )?;
            } else {
                writeln!(
                    output,
                    "OK CATALOG_HEALTHY generation={} sequence={}",
                    report.catalog_generation, report.sequence
                )?;
            }
        }
    }
    output.flush()?;
    Ok(())
}

fn archive_status(output: &mut impl Write, label: &str, status: ArchiveReport) -> io::Result<()> {
    writeln!(output, "OK {label} members={} bytes={}", status.members, status.payload_bytes)
}

fn write_text(output: &mut impl Write, audit: &AuditReport) -> io::Result<()> {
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

fn text_frame(output: &mut impl Write, frame: &JournalFrame) -> io::Result<()> {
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

fn text_segment(output: &mut impl Write, file: &SegmentAudit) -> io::Result<()> {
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

fn write_tsv(output: &mut impl Write, audit: &AuditReport) -> io::Result<()> {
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
            output, "segment\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            file.segment, file.file_bytes, file.active_records, file.retained_records,
            file.unindexed_records, file.unindexed_record_bytes, file.scanned_to, u8::from(file.complete),
        )?;
    }
    for finding in &audit.findings {
        tsv_finding(output, finding)?;
    }
    Ok(())
}

fn tsv_finding(output: &mut impl Write, finding: &AuditFinding) -> io::Result<()> {
    let segment = finding.segment.map_or("-".to_string(), |value| value.to_string());
    let message = finding.detail.replace(['\t', '\r', '\n'], " ");
    writeln!(output, "finding\t{}\t{segment}\t{}\t{message}", finding.kind.name(), finding.offset)
}
