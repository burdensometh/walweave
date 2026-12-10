use std::collections::VecDeque;

use crate::index::Catalog;
use crate::wal::{Journal, Operation, WAL_HEADER_BYTES};
use crate::{Error, Result};

use super::report::{FindingKind, Findings};
use super::{AuditOptions, JournalFrame};

pub(super) struct Timeline {
    pub(super) total: u64,
    pub(super) frames: Vec<JournalFrame>,
}

pub(super) fn inspect(
    journal: &mut Journal,
    catalog: &Catalog,
    options: AuditOptions,
    findings: &mut Findings,
) -> Result<Timeline> {
    let mut frames = VecDeque::with_capacity(options.journal_frames);
    let mut checkpoint_seen = catalog.wal_offset == WAL_HEADER_BYTES && catalog.txid == 0;
    let mut last_sequence = 0u64;
    let replay = journal.visit(WAL_HEADER_BYTES, 0, |entry, start, end| {
        let (sequence, records) = match &entry.operation {
            Operation::Commit { sequence, changes } | Operation::BulkCommit { sequence, changes } => {
                if last_sequence.checked_add(1) != Some(*sequence) {
                    return Err(Error::corrupt(format!("historical commit sequence at journal byte {start}")));
                }
                last_sequence = *sequence;
                (Some(*sequence), changes.len())
            }
            Operation::Move { changes } => (None, changes.len()),
        };
        if end == catalog.wal_offset {
            if entry.txid != catalog.txid || last_sequence != catalog.sequence {
                return Err(Error::corrupt("catalog does not match historical journal boundary"));
            }
            checkpoint_seen = true;
        }
        if options.journal_frames > 0 {
            if frames.len() == options.journal_frames {
                frames.pop_front();
            }
            frames.push_back(JournalFrame {
                txid: entry.txid,
                start,
                end,
                sequence,
                records,
                checkpointed: end <= catalog.wal_offset,
            });
        }
        Ok(())
    })?;
    if !checkpoint_seen {
        return Err(Error::corrupt("catalog offset is not a complete journal boundary"));
    }
    if replay.discarded_tail() != 0 {
        findings.push(FindingKind::IncompleteJournalTail, None, replay.end, || {
            format!("{} bytes at the end of the journal", replay.discarded_tail())
        });
    }
    Ok(Timeline { total: replay.records, frames: frames.into_iter().collect() })
}
