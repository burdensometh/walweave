use std::collections::{BTreeMap, BTreeSet};

use crate::index::{Index, Row};
use crate::value::{Reference, Segments};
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CleanReport {
    pub generation: u64,
    pub segments_removed: usize,
    pub segments_pinned: usize,
    pub versions_pruned: usize,
    pub records_relocated: usize,
    pub bytes_removed: u64,
    pub bytes_relocated: u64,
    /// Physical bytes avoided because a relocation stored smaller payloads.
    pub bytes_freed: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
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
    segments: &Segments,
) -> Result<Selected> {
    let retained = index.compact(snapshots);
    account(&retained, index.stats().versions, segments)
}

/// Account against the authoritative published index, as used after a
/// checkpoint when leases may have closed.
pub(crate) fn authoritative(index: &Index, segments: &Segments) -> Result<Selected> {
    account(index, index.stats().versions, segments)
}

fn account(retained: &Index, versions_before: usize, segments: &Segments) -> Result<Selected> {
    let files = segments.list()?;
    let active = segments.active_id();
    let frames = physical_frames(segments)?;
    let mut rows = BTreeMap::<u64, Vec<Row>>::new();
    let mut weights = BTreeMap::<u64, Weight>::new();
    let mut addresses = BTreeSet::new();
    for row in retained.rows() {
        let Some(reference) = row.version.reference else {
            continue;
        };
        check_unique(&mut addresses, reference)?;
        let stored = frames
            .get(&(reference.segment, reference.offset))
            .copied()
            .ok_or_else(|| {
                Error::corrupt(format!(
                    "no physical frame for segment {} offset {}",
                    reference.segment, reference.offset
                ))
            })?;
        let weight = weights.entry(reference.segment).or_default();
        let physical = reference.record_bytes(row.key.len(), stored);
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
        let payload = file.bytes.saturating_sub(crate::value::SEGMENT_HEADER_BYTES);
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

/// Stored payload lengths for every physical frame, keyed by address.
pub(crate) fn physical_frames(segments: &Segments) -> Result<BTreeMap<(u64, u64), u32>> {
    let mut frames = BTreeMap::new();
    for file in segments.list()? {
        segments.walk(file.id, |offset, _end, _reference, _key, _version, stored| {
            frames.insert((file.id, offset), stored);
            Ok(())
        })?;
    }
    Ok(frames)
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
