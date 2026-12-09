use std::collections::{BTreeMap, BTreeSet};

use crate::index::{Index, Row};
use crate::value::{Reference, SegmentInfo, SEGMENT_HEADER_BYTES};
use crate::{Error, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SegmentUsage {
    pub segment: u64,
    pub physical_bytes: u64,
    pub referenced_bytes: u64,
    pub pinned_bytes: u64,
    pub reclaimable_bytes: u64,
    pub references: usize,
    pub active: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReclaimPlan {
    pub segments: Vec<SegmentUsage>,
    pub versions_before: usize,
    pub versions_retained: usize,
}

/// Maximum bytes a single cleaning round is allowed to relocate. Chosen above
/// the largest legal value record so an oversized value can always be freed by
/// raising the budget instead of being permanently blocked.
pub const MAX_CLEAN_BUDGET: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CleanReport {
    pub generation: u64,
    pub segments_removed: usize,
    pub segments_pinned: usize,
    pub versions_pruned: usize,
    pub records_relocated: usize,
    pub bytes_removed: u64,
    pub bytes_relocated: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    /// Records whose physical size exceeds the round's budget. They stay in
    /// their original segment and keep that segment from being removed.
    pub values_blocked: usize,
    pub bytes_blocked: u64,
    /// Eligible segments that still hold records after the round (at least one
    /// record was relocated away, or an oversized record blocked removal).
    pub segments_partial: usize,
}

#[derive(Default)]
struct Weight {
    bytes: u64,
    pinned: u64,
    count: usize,
}

pub(crate) struct Selected {
    pub(crate) plan: ReclaimPlan,
    pub(crate) rows: BTreeMap<u64, Vec<Row>>,
}

pub(crate) fn estimate(
    index: &Index,
    snapshots: &BTreeSet<u64>,
    files: Vec<SegmentInfo>,
    active: Option<u64>,
) -> Result<Selected> {
    let retained = index.compact(snapshots);
    account(&retained, index.stats().versions, files, active)
}

pub(crate) fn authoritative(
    index: &Index,
    files: Vec<SegmentInfo>,
    active: Option<u64>,
) -> Result<Selected> {
    account(index, index.stats().versions, files, active)
}

fn account(
    retained: &Index,
    versions_before: usize,
    files: Vec<SegmentInfo>,
    active: Option<u64>,
) -> Result<Selected> {
    let mut rows = BTreeMap::<u64, Vec<Row>>::new();
    let mut weights = BTreeMap::<u64, Weight>::new();
    let mut addresses = BTreeSet::new();
    for row in retained.rows() {
        let Some(reference) = row.version.reference else {
            continue;
        };
        check_unique(&mut addresses, reference)?;
        let weight = weights.entry(reference.segment).or_default();
        let physical = reference.record_bytes(row.key.len());
        weight.bytes += physical;
        weight.count += 1;
        if retained.visible(&row.key, retained.sequence()) != Some(row.version.clone()) {
            weight.pinned += physical;
        }
        rows.entry(reference.segment).or_default().push(row);
    }

    let mut usage = Vec::with_capacity(files.len());
    for file in files {
        let weight = weights.remove(&file.id).unwrap_or_default();
        let payload = file.bytes.saturating_sub(SEGMENT_HEADER_BYTES);
        if weight.bytes > payload {
            return Err(Error::corrupt(format!("references exceed segment {} size", file.id)));
        }
        let reclaimable = if weight.count == 0 {
            file.bytes
        } else {
            payload - weight.bytes
        };
        usage.push(SegmentUsage {
            segment: file.id,
            physical_bytes: file.bytes,
            referenced_bytes: weight.bytes,
            pinned_bytes: weight.pinned,
            reclaimable_bytes: reclaimable,
            references: weight.count,
            active: active == Some(file.id),
        });
    }
    if let Some((&segment, _)) = weights.first_key_value() {
        return Err(Error::corrupt(format!("referenced segment {segment} is missing")));
    }
    Ok(Selected {
        plan: ReclaimPlan {
            segments: usage,
            versions_before,
            versions_retained: retained.stats().versions,
        },
        rows,
    })
}

fn check_unique(addresses: &mut BTreeSet<(u64, u64)>, reference: Reference) -> Result<()> {
    if !addresses.insert((reference.segment, reference.offset)) {
        return Err(Error::corrupt(format!(
            "duplicate ownership of segment {} offset {}",
            reference.segment, reference.offset
        )));
    }
    Ok(())
}
