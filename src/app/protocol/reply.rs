use std::fmt::Write;

use walweave::follow::{FollowEvent, FollowLeaseInfo, FollowPage};
use walweave::index::Version;
use walweave::reclaim::{CleanReport, SegmentUsage};
use walweave::recovery::{CheckpointInfo, Engine, StoreStats};
use walweave::snapshot::{MultiRead, ReadEntry, ValueStatus};
use walweave::value::SegmentRecord;
use walweave::{Error, Mutation, Result};

use super::{append_hex, Command};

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

pub(crate) fn respond(engine: &Engine, command: Command) -> Result<String> {
    match command {
        Command::Ping => Ok(format!("OK PONG {}", std::process::id())),
        Command::Commit(batch) => Ok(format!("OK COMMIT {}", engine.commit(batch)?)),
        Command::Get { key, request } => Ok(value(engine.get(request, &key)?)),
        Command::MultiGet { keys, request } => Ok(multi_get(engine.multi_get(request, &keys)?)),
        Command::Scan(request) => Ok(scan(engine.scan(request)?)),
        Command::History { key, request, limit } => Ok(history(engine.history(request, &key, limit)?)),
        Command::Open => {
            let snapshot = engine.open_snapshot()?;
            Ok(format!("OK SNAPSHOT {} {}", snapshot.token, snapshot.sequence))
        }
        Command::Close(token) => {
            engine.close_snapshot(token)?;
            Ok(format!("OK CLOSED {token}"))
        }
        Command::Snapshots => {
            let entries = engine.snapshots()?;
            let mut output = format!("OK SNAPSHOTS {}", entries.len());
            for entry in entries {
                write!(output, " {}:{}", entry.token, entry.sequence).unwrap();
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
        Command::FollowOpen { after, name } => {
            let info = engine.follow_open(after, name)?;
            Ok(follow_open(&info))
        }
        Command::FollowNext { token, limit } => {
            let page = engine.follow_next(token, limit)?;
            Ok(follow_page(&page, limit))
        }
        Command::FollowAck { token, sequence } => Ok(follow_ack(engine.follow_ack(token, sequence)?)),
        Command::FollowClose(token) => {
            engine.follow_close(token)?;
            Ok(format!("OK FOLLOW CLOSE {token}"))
        }
        Command::FollowList => Ok(follow_list(engine.follow_list()?)),
        Command::FollowStatus => {
            let (head, leases) = engine.follow_status()?;
            Ok(format!("OK FOLLOW STATUS sequence={head} leases={leases}"))
        }
        Command::FollowOnce(after) => match engine.follow_cursor(after)? {
            Some(event) => Ok(follow_commit(&event)),
            None => {
                let (head, _) = engine.follow_status()?;
                Ok(format!("OK FOLLOW UPTO_DATE {after} {head}"))
            }
        },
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

fn write_follow_mutation(output: &mut String, mutation: &Mutation) {
    match mutation {
        Mutation::Put { key, value } => {
            output.push(' ');
            append_hex(output, key);
            output.push(' ');
            field(output, value);
        }
        Mutation::Delete { key } => {
            output.push(' ');
            append_hex(output, key);
            output.push(' ');
            output.push('-');
        }
    }
}

/// Single-commit reply. The change encoding after `sequence count` is identical
/// to a `BATCH` request: `KEY_HEX VALUE_HEX`, `KEY_HEX _` for an empty value
/// and `KEY_HEX -` for a deletion.
fn follow_commit(event: &FollowEvent) -> String {
    let mut output = format!("OK FOLLOW COMMIT {} {}", event.sequence, event.mutations.len());
    for mutation in &event.mutations {
        write_follow_mutation(&mut output, mutation);
    }
    output
}

fn follow_page(page: &FollowPage, requested_limit: usize) -> String {
    if page.events.is_empty() {
        return format!("OK FOLLOW EMPTY {} {} {}", page.token, page.cursor, page.head);
    }
    if requested_limit == 1 && page.events.len() == 1 {
        return follow_commit(&page.events[0]);
    }
    let mut output = format!(
        "OK FOLLOW PAGE {} {} {}",
        page.events.len(),
        page.cursor,
        page.head,
    );
    for event in &page.events {
        write!(output, " {} {}", event.sequence, event.mutations.len()).unwrap();
        for mutation in &event.mutations {
            write_follow_mutation(&mut output, mutation);
        }
    }
    output
}

fn follow_open(info: &FollowLeaseInfo) -> String {
    let mut output = format!(
        "OK FOLLOW OPEN {} {} {}",
        info.token, info.cursor, info.head
    );
    if let Some(name) = &info.name {
        write!(output, " {name}").unwrap();
    }
    output
}

fn follow_ack(info: FollowLeaseInfo) -> String {
    format!("OK FOLLOW ACK {} {}", info.token, info.cursor)
}

fn follow_list(entries: Vec<FollowLeaseInfo>) -> String {
    let mut output = format!("OK FOLLOW LIST {}", entries.len());
    for entry in entries {
        write!(
            output, " {}:{}:{}",
            entry.token, entry.cursor, entry.delivered
        )
        .unwrap();
        if let Some(name) = entry.name {
            write!(output, ":{name}").unwrap();
        }
    }
    output
}
