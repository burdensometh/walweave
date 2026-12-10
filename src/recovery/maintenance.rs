use crate::reclaim::{authoritative, copy_batch, estimate, CleanReport, ReclaimPlan};
use crate::wal::Operation;
use crate::{Error, Result, MAX_INGEST_MUTATIONS, MAX_MUTATIONS};

use super::control::Boundary;
use super::engine::{CheckpointInfo, Engine};
use super::writer::Writer;

impl Engine {
    pub fn flush(&self) -> Result<CheckpointInfo> {
        let mut writer = self.writer()?;
        let merge = writer.disk.must_merge();
        self.health.write(|| self.checkpoint(&mut writer, merge))
    }

    pub fn compact(&self) -> Result<CheckpointInfo> {
        let mut writer = self.writer()?;
        self.health.write(|| self.checkpoint(&mut writer, true))
    }

    fn checkpoint(&self, writer: &mut Writer, merge: bool) -> Result<CheckpointInfo> {
        let state = self.views.read()?;
        let sequence = state.index.sequence();
        let before = state.index.stats();
        let end = writer.journal.end();
        let compacted = merge.then(|| state.index.compact(&state.views()));
        if !merge && before.pending_versions == 0 {
            let catalog = writer.disk.catalog();
            return Ok(CheckpointInfo {
                generation: catalog.generation,
                sequence,
                runs: catalog.runs.len(),
                versions_pruned: 0,
                obsolete_runs_removed: 0,
            });
        }
        let stage = match &compacted {
            Some(index) => writer.disk.stage(sequence, writer.txid, end, true, index.rows())?,
            // A bulk load leaves more dirty rows than fits one journal
            // transaction; fold the whole index into one immutable run so the
            // catalog watermark advances past that transaction.
            None => {
                let rows = state.index.dirty_rows().take(MAX_INGEST_MUTATIONS + 1).collect::<Vec<_>>();
                if rows.len() > MAX_INGEST_MUTATIONS {
                    let compacted = state.index.compact(&state.views());
                    writer.disk.stage(sequence, writer.txid, end, false, compacted.rows())?
                } else {
                    writer.disk.stage(sequence, writer.txid, end, false, rows.into_iter())?
                }
            }
        };
        drop(state);
        self.control.arrive(Boundary::RunSynced);
        writer.disk.publish(stage)?;
        self.control.arrive(Boundary::CatalogPublished);
        let mut state = self.views.write()?;
        if let Some(index) = compacted {
            state.index = index;
        } else {
            state.index.clear_dirty();
        }
        let versions_pruned = before.versions - state.index.stats().versions;
        drop(state);
        let obsolete_runs_removed = writer.disk.remove_unlisted()?;
        let catalog = writer.disk.catalog();
        Ok(CheckpointInfo {
            generation: catalog.generation,
            sequence,
            runs: catalog.runs.len(),
            versions_pruned,
            obsolete_runs_removed,
        })
    }

    pub fn plan_reclaim(&self) -> Result<ReclaimPlan> {
        self.health.ensure()?;
        let writer = self.writer()?;
        self.health.ensure()?;
        let state = self.views.read()?;
        let selection = estimate(
            &state.index,
            &state.views(),
            writer.segments.list()?,
            writer.segments.active_id(),
        )?;
        Ok(selection.plan)
    }

    pub fn clean(&self, limit: usize) -> Result<CleanReport> {
        if !(1..=256).contains(&limit) {
            return Err(Error::invalid("clean segment limit must be 1..256"));
        }
        let mut writer = self.writer()?;
        self.health.write(|| self.clean_with_writer(&mut writer, limit))
    }

    fn clean_with_writer(&self, writer: &mut Writer, limit: usize) -> Result<CleanReport> {
        let checkpoint = self.checkpoint(writer, true)?;
        let mut selection = {
            let state = self.views.read()?;
            // A lease can close after its version entered the durable run.
            // Space reclamation uses the run's entire published reference set.
            authoritative(&state.index, writer.segments.list()?, writer.segments.active_id())?
        };
        let mut report = CleanReport {
            generation: checkpoint.generation,
            versions_pruned: checkpoint.versions_pruned,
            segments_pinned: selection.plan.segments.iter().filter(|usage| usage.pinned_bytes > 0).count(),
            bytes_before: selection.plan.segments.iter().map(|usage| usage.physical_bytes).sum(),
            ..CleanReport::default()
        };
        let candidates = selection
            .plan
            .segments
            .iter()
            .filter(|usage| !usage.active && usage.pinned_bytes == 0 && usage.reclaimable_bytes > 0)
            .map(|usage| usage.segment)
            .take(limit)
            .collect::<Vec<_>>();
        if !candidates.is_empty() && writer.segments.active_id().is_none() {
            // Keep an allocated identifier above files that are eligible for deletion.
            writer.segments.rotate()?;
        }

        for id in candidates {
            let rows = selection.rows.remove(&id).unwrap_or_default();
            for group in rows.chunks(MAX_MUTATIONS) {
                let batch = copy_batch(&mut writer.segments, group)?;
                self.control.arrive(Boundary::RelocationValuesSynced);
                let records = batch.changes.len();
                let operation = writer.record(Operation::Move { changes: batch.changes })?;
                self.control.arrive(Boundary::RelocationWalSynced);
                self.views.write()?.index.apply(operation)?;
                report.records_relocated += records;
                report.bytes_relocated += batch.bytes;
            }
            {
                let _readers = self.views.retire()?;
                self.control.arrive(Boundary::BeforeSegmentDelete);
                report.bytes_removed += writer.segments.remove(id)?;
                self.control.arrive(Boundary::SegmentDeleted);
                report.segments_removed += 1;
            }
        }
        report.bytes_after = writer.segments.list()?.iter().map(|file| file.bytes).sum();
        Ok(report)
    }
}
