use crate::reclaim::{
    authoritative, copy_batch, estimate, CleanReport, ReclaimPlan, MAX_CLEAN_BUDGET,
};
use crate::wal::Operation;
use crate::{Error, Result, MAX_MUTATIONS};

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
            None => writer.disk.stage(sequence, writer.txid, end, false, state.index.dirty_rows())?,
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

    /// Relocate live value records while capping the physical bytes copied in
    /// this round. Records that fit the budget are moved even when their whole
    /// segment does not; the segment is removed only once every record has left
    /// it. A record larger than the budget stays in place and is reported as
    /// blocked while the remaining records keep progressing. Each relocation is
    /// journaled before the old segment is deleted, so an interrupted round can
    /// be continued simply by calling `clean` again after reopening the store.
    pub fn clean(&self, budget_bytes: u64) -> Result<CleanReport> {
        if !(1..=MAX_CLEAN_BUDGET).contains(&budget_bytes) {
            return Err(Error::invalid(format!(
                "clean byte budget must be 1..{MAX_CLEAN_BUDGET}"
            )));
        }
        let mut writer = self.writer()?;
        self.health.write(|| self.clean_with_writer(&mut writer, budget_bytes))
    }

    fn clean_with_writer(&self, writer: &mut Writer, budget: u64) -> Result<CleanReport> {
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
        // Any sealed, unpinned segment is a candidate even when it holds only
        // live bytes: the budget can still relocate its records across rounds.
        let candidates = selection
            .plan
            .segments
            .iter()
            .filter(|usage| !usage.active && usage.pinned_bytes == 0)
            .map(|usage| usage.segment)
            .collect::<Vec<_>>();
        if !candidates.is_empty() && writer.segments.active_id().is_none() {
            // Keep an allocated identifier above files that are eligible for deletion.
            writer.segments.rotate()?;
        }

        let mut remaining = budget;
        for id in candidates {
            let rows = selection.rows.remove(&id).unwrap_or_default();
            // Plan the round for this segment before touching storage: oversized
            // records block, everything else moves while the budget allows it.
            let mut movable = Vec::with_capacity(rows.len());
            let mut leftovers = 0usize;
            for row in &rows {
                let reference = row.version.reference.expect("selection only keeps live records");
                let physical = reference.record_bytes(row.key.len());
                if physical > budget {
                    report.values_blocked += 1;
                    report.bytes_blocked += physical;
                    leftovers += 1;
                    continue;
                }
                if physical > remaining {
                    leftovers += 1;
                    continue;
                }
                remaining -= physical;
                movable.push(row.clone());
            }

            for group in movable.chunks(MAX_MUTATIONS) {
                let batch = copy_batch(&mut writer.segments, group)?;
                self.control.arrive(Boundary::RelocationValuesSynced);
                let records = batch.changes.len();
                let operation = writer.record(Operation::Move { changes: batch.changes })?;
                self.control.arrive(Boundary::RelocationWalSynced);
                self.views.write()?.index.apply(operation)?;
                report.records_relocated += records;
                report.bytes_relocated += batch.bytes;
            }

            if leftovers > 0 {
                // The segment still owns records: a later round (or a larger
                // budget for the blocked ones) has to finish draining it.
                report.segments_partial += 1;
                continue;
            }
            let _readers = self.views.retire()?;
            self.control.arrive(Boundary::BeforeSegmentDelete);
            report.bytes_removed += writer.segments.remove(id)?;
            self.control.arrive(Boundary::SegmentDeleted);
            report.segments_removed += 1;
        }
        report.bytes_after = writer.segments.list()?.iter().map(|file| file.bytes).sum();
        Ok(report)
    }
}
