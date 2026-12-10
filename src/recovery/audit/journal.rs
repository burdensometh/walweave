use std::collections::VecDeque;

use crate::index::{Catalog, Index};
use crate::wal::{Journal, Operation, WAL_HEADER_BYTES};
use crate::{Error, Result};

use super::report::{FindingKind, Findings};
use super::{AuditOptions, JournalFrame};

pub(super) struct Timeline {
    pub(super) total: u64,
    pub(super) frames: Vec<JournalFrame>,
    pub(super) last_txid: u64,
    pub(super) uncheckpointed: u64,
    pub(super) incomplete_tail: u64,
}

/// Walk the captured journal up to its recorded length while applying every
/// entry to `index`.
///
/// Frames at or before the checkpoint offset must agree with the catalog;
/// later frames advance the transaction and commit sequence by one each. The
/// walk stops at the captured length, so later appends to the live journal
/// cannot disturb this state.
pub(super) fn inspect(
    journal: &mut Journal,
    length: u64,
    catalog: &Catalog,
    index: &mut Index,
    options: AuditOptions,
    findings: &mut Findings,
) -> Result<Timeline> {
    let mut frames = VecDeque::with_capacity(options.journal_frames);
    let mut checkpoint_seen = catalog.wal_offset == WAL_HEADER_BYTES && catalog.txid == 0;
    let mut last_sequence = 0u64;
    let mut last_txid = catalog.txid;
    let mut uncheckpointed = 0u64;
    let replayed = journal.visit_to(WAL_HEADER_BYTES, 0, length, |entry, start, end| {
        let (sequence, records) = match &entry.operation {
            Operation::Commit { sequence, changes } => {
                if last_sequence.checked_add(1) != Some(*sequence) {
                    return Err(Error::corrupt(format!("historical commit sequence at journal byte {start}")));
                }
                last_sequence = *sequence;
                (Some(*sequence), changes.len())
            }
            Operation::Move { changes } => (None, changes.len()),
        };
        if end <= catalog.wal_offset {
            if end == catalog.wal_offset {
                if entry.txid != catalog.txid || last_sequence != catalog.sequence {
                    return Err(Error::corrupt("catalog does not match historical journal boundary"));
                }
                checkpoint_seen = true;
            }
        } else {
            // The captured runs already cover the checkpoint; only later
            // frames are replayed onto the restored index.
            index.apply(entry.operation)?;
            last_txid = entry.txid;
            uncheckpointed += 1;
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
    let incomplete_tail = length.saturating_sub(replayed.end);
    if incomplete_tail != 0 {
        findings.push(FindingKind::IncompleteJournalTail, None, replayed.end, || {
            format!("{incomplete_tail} bytes at the end of the journal")
        });
    }
    Ok(Timeline {
        total: replayed.records,
        frames: frames.into_iter().collect(),
        last_txid,
        uncheckpointed,
        incomplete_tail,
    })
}
