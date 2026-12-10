use std::fmt::Write;

use walweave::index::Version;
use walweave::reclaim::{CleanReport, SegmentUsage};
use walweave::recovery::{CheckpointInfo, Engine, StoreStats};
use walweave::snapshot::{MultiRead, ReadEntry, ReadRequest, ScanRequest, ValueStatus};
use walweave::value::SegmentRecord;
use walweave::{Error, Result};

use super::{append_hex, Command, View};

pub(crate) struct ErrorReply<'a>(pub(crate) &'a Error);

impl std::fmt::Display for ErrorReply<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ERR {} ", self.0.code())?;
        for character in self.0.to_string().chars().take(2048) {
            f.write_char(if character.is_control() { ' ' } else { character })?;
        }
        Ok(())
    }
}

fn field(output: &mut String, bytes: &[u8]) {
    if bytes.is_empty() {
        output.push('_');
    } else {
        append_hex(output, bytes);
    }
}

/// Translate a wire-level view into a token view, resolving durable names.
fn resolve(engine: &Engine, view: &View) -> Result<ReadRequest> {
    match view {
        View::Latest => Ok(ReadRequest::Latest),
        View::Token(token) => Ok(ReadRequest::Snapshot(*token)),
        View::Named(name) => Ok(ReadRequest::Snapshot(engine.snapshot_token(name)?)),
    }
}

/// Names are echoed as `@hex` on the wire so they round-trip exactly.
fn encode_name(name: &[u8]) -> String {
    let mut output = String::from("@");
    append_hex(&mut output, name);
    output
}

pub(crate) fn respond(engine: &Engine, command: Command) -> Result<String> {
    match command {
        Command::Ping => Ok(format!("OK PONG {}", std::process::id())),
        Command::Commit(batch) => Ok(format!("OK COMMIT {}", engine.commit(batch)?)),
        Command::Get { key, view } => Ok(value(engine.get(resolve(engine, &view)?, &key)?)),
        Command::MultiGet { keys, view } => {
            Ok(multi_get(engine.multi_get(resolve(engine, &view)?, &keys)?))
        }
        Command::Scan { start, end, limit, view } => Ok(scan(engine.scan(ScanRequest {
            view: resolve(engine, &view)?,
            start,
            end,
            limit,
        })?)),
        Command::History { key, view, limit } => {
            Ok(history(engine.history(resolve(engine, &view)?, &key, limit)?))
        }
        Command::Open => {
            let snapshot = engine.open_snapshot()?;
            Ok(format!("OK SNAPSHOT {} {}", snapshot.token, snapshot.sequence))
        }
        Command::Save(name) => {
            let snapshot = engine.save_snapshot(&name)?;
            Ok(format!(
                "OK SNAPSHOT {} {} {}",
                snapshot.token,
                snapshot.sequence,
                encode_name(&name),
            ))
        }
        Command::Close(token) => {
            engine.close_snapshot(token)?;
            Ok(format!("OK CLOSED {token}"))
        }
        Command::CloseName(name) => {
            let token = engine.snapshot_token(&name)?;
            engine.close_snapshot(token)?;
            Ok(format!("OK CLOSED {}", encode_name(&name)))
        }
        Command::Release(name) => {
            engine.release_snapshot(&name)?;
            Ok(format!("OK RELEASED {}", encode_name(&name)))
        }
        Command::Snapshots => {
            let entries = engine.snapshots()?;
            let mut output = format!("OK SNAPSHOTS {}", entries.len());
            for entry in entries {
                match &entry.name {
                    Some(name) => {
                        write!(output, " {}:{}:{}", entry.token, entry.sequence, encode_name(name))
                            .unwrap();
                    }
                    None => {
                        write!(output, " {}:{}", entry.token, entry.sequence).unwrap();
                    }
                }
            }
            Ok(output)
        }
        Command::Flush => Ok(checkpoint("FLUSH", engine.flush()?)),
        Command::Compact => Ok(checkpoint("COMPACT", engine.compact()?)),
        Command::Rotate => Ok(format!("OK ROTATE {}", engine.rotate()?)),
        Command::Plan => {
            let plan = engine.plan_reclaim()?;
            let mut output = format!(
                "OK PLAN versions_before={} versions_retained={} segments={}",
                plan.versions_before, plan.versions_retained, plan.segments.len(),
            );
            for segment in plan.segments {
                usage(&mut output, &segment);
            }
            Ok(output)
        }
        Command::Clean(limit) => Ok(clean(engine.clean(limit)?)),
        Command::Verify => {
            let report = engine.verify()?;
            Ok(format!(
                "OK VERIFY sequence={} references={} logical_bytes={} allocated_bytes={}",
                report.sequence, report.references, report.logical_bytes, report.allocated_bytes
            ))
        }
        Command::Stats => Ok(stats(engine.stats()?)),
        Command::Runs => Ok(runs(engine.stats()?)),
        Command::Segments => Ok(segments(engine.stats()?)),
        Command::Segment { id, after, limit } => Ok(records(engine.inspect_segment(id, after, limit)?)),
    }
}

fn value(status: ValueStatus) -> String {
    match status {
        ValueStatus::Absent => "OK ABSENT".into(),
        ValueStatus::Deleted { version } => format!("OK DELETED {version}"),
        ValueStatus::Present { version, bytes } => {
            let mut output = format!("OK VALUE {version} ");
            output.reserve(bytes.len().saturating_mul(2));
            field(&mut output, &bytes);
            output
        }
    }
}

fn scan(rows: Vec<ReadEntry>) -> String {
    let mut output = format!("OK SCAN {}", rows.len());
    for row in rows {
        output.push(' ');
        field(&mut output, &row.key);
        write!(&mut output, ":{}:", row.version).unwrap();
        field(&mut output, &row.bytes);
    }
    output
}

fn multi_get(results: MultiRead) -> String {
    let mut output = format!(
        "OK MULTIGET {} {}",
        results.sequence,
        results.values.len()
    );
    for item in results.values {
        match item {
            ValueStatus::Absent => output.push_str(" -"),
            ValueStatus::Deleted { version } => {
                write!(output, " d:{version}").unwrap();
            }
            ValueStatus::Present { version, bytes } => {
                write!(output, " v:{version}:").unwrap();
                field(&mut output, &bytes);
            }
        }
    }
    output
}

fn history(versions: Vec<Version>) -> String {
    let mut output = format!("OK HISTORY {}", versions.len());
    for version in versions {
        write!(output, " {}:", version.sequence).unwrap();
        if let Some(reference) = version.reference {
            write!(output, "{}:{}:{}:{:08x}", reference.segment, reference.offset, reference.size, reference.checksum).unwrap();
        } else {
            output.push('-');
        }
    }
    output
}

fn checkpoint(label: &str, info: CheckpointInfo) -> String {
    format!(
        "OK {label} generation={} sequence={} runs={} pruned={} removed_runs={}",
        info.generation, info.sequence, info.runs, info.versions_pruned, info.obsolete_runs_removed
    )
}

fn usage(output: &mut String, entry: &SegmentUsage) {
    write!(
        output, " {}:{}:{}:{}:{}:{}:{}",
        entry.segment, entry.physical_bytes, entry.referenced_bytes, entry.pinned_bytes,
        entry.reclaimable_bytes, entry.references, u8::from(entry.active),
    ).unwrap();
}

fn clean(report: CleanReport) -> String {
    format!(
        "OK CLEAN generation={} removed={} pinned={} pruned={} moved={} removed_bytes={} moved_bytes={} before={} after={}",
        report.generation, report.segments_removed, report.segments_pinned, report.versions_pruned,
        report.records_relocated, report.bytes_removed, report.bytes_relocated, report.bytes_before, report.bytes_after,
    )
}

fn stats(report: StoreStats) -> String {
    let allocated: u64 = report.segments.iter().map(|file| file.bytes).sum();
    format!(
        concat!(
            "OK STATS sequence={} keys={} versions={} tombstones={} pending={} ",
            "generation={} runs={} txid={} checkpoint_offset={} wal_offset={} replayed={} ",
            "trimmed={} segments={} active={} allocated={} snapshots={} oldest_ms={} available={}"
        ),
        report.index.sequence, report.index.keys, report.index.versions, report.index.tombstones,
        report.index.pending_versions, report.catalog_generation, report.runs.len(),
        report.journal.last_txid, report.journal.checkpoint_offset, report.journal.active_offset,
        report.journal.recovered_records, report.journal.recovered_tail_bytes,
        report.segments.len(), report.active_segment.unwrap_or(0), allocated, report.snapshots,
        report.oldest_snapshot_millis, report.available,
    )
}

fn runs(report: StoreStats) -> String {
    let mut output = format!("OK RUNS {}", report.runs.len());
    for run in report.runs {
        write!(output, " {}:{}:{}", run.id, run.rows, run.bytes).unwrap();
    }
    output
}

fn segments(report: StoreStats) -> String {
    let mut output = format!("OK SEGMENTS {}", report.segments.len());
    for segment in report.segments {
        let active = report.active_segment == Some(segment.id);
        write!(output, " {}:{}:{}", segment.id, segment.bytes, u8::from(active)).unwrap();
    }
    output
}

fn records(records: Vec<SegmentRecord>) -> String {
    let mut output = format!("OK SEGMENT {}", records.len());
    for record in records {
        write!(
            output, " {}:{}:{}:{:08x}:",
            record.reference.offset, record.version, record.reference.size, record.reference.checksum,
        ).unwrap();
        field(&mut output, &record.key);
    }
    output
}
