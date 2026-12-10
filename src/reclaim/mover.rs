use crate::index::Row;
use crate::value::Segments;
use crate::wal::MoveChange;
use crate::{Error, Result};

pub(crate) struct CopyBatch {
    pub(crate) changes: Vec<MoveChange>,
    pub(crate) source_bytes: u64,
    pub(crate) stored_bytes: u64,
}

/// Move rows out of a selected segment. Each value is read at its current
/// encoding, decoded, then stored compressed when that makes the new frame
/// smaller. Old and new frames both remain readable: readers resolve their
/// reference through the index, which the relocation journal frame updates.
pub(crate) fn copy_batch(segments: &mut Segments, rows: &[Row]) -> Result<CopyBatch> {
    let mut batch = CopyBatch {
        changes: Vec::with_capacity(rows.len()),
        source_bytes: 0,
        stored_bytes: 0,
    };
    for row in rows {
        let version = row.version.sequence;
        let old = row
            .version
            .reference
            .ok_or_else(|| Error::corrupt("segment copy plan contained tombstone"))?;
        let (contents, source_stored) =
            Segments::read_stored_at(segments.directory(), old, &row.key, version)?;
        let appended = segments.append_compressed(&row.key, version, &contents)?;
        let new = appended.reference;
        if new.segment == old.segment {
            return Err(Error::corrupt("relocation stayed inside its source segment"));
        }
        batch.source_bytes += old.record_bytes(row.key.len(), source_stored);
        batch.stored_bytes += new.record_bytes(row.key.len(), appended.stored_len);
        batch.changes.push(MoveChange { key: row.key.clone(), version, old, new });
    }
    segments.sync_data()?;
    Ok(batch)
}
