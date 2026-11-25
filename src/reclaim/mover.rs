use crate::index::Row;
use crate::value::Segments;
use crate::wal::MoveChange;
use crate::{Error, Result};

pub(crate) struct CopyBatch {
    pub(crate) changes: Vec<MoveChange>,
    pub(crate) bytes: u64,
}

pub(crate) fn copy_batch(segments: &mut Segments, rows: &[Row]) -> Result<CopyBatch> {
    let mut batch = CopyBatch {
        changes: Vec::with_capacity(rows.len()),
        bytes: 0,
    };
    for row in rows {
        let version = row.version.sequence;
        let old = row
            .version
            .reference
            .ok_or_else(|| Error::corrupt("segment copy plan contained tombstone"))?;
        let contents = Segments::read_at(segments.directory(), old, &row.key, version)?;
        let new = segments.append(&row.key, version, &contents)?;
        if new.segment == old.segment || new.size != old.size || new.checksum != old.checksum {
            return Err(Error::corrupt("relocation did not preserve record identity"));
        }
        batch.bytes += new.record_bytes(row.key.len());
        batch.changes.push(MoveChange { key: row.key.clone(), version, old, new });
    }
    segments.sync_data()?;
    Ok(batch)
}
