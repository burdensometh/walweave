use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

use crate::index::{Index, Row};
use crate::value::{Reference, SegmentInfo};
use crate::Result;

use super::capture::Captured;
use super::report::{FindingKind, Findings};
use super::SegmentAudit;

#[derive(Default)]
pub(super) struct PhysicalSurvey {
    pub(super) live_values: usize,
    pub(super) retained_values: usize,
    pub(super) segments: Vec<SegmentAudit>,
}

struct Owner {
    row: Row,
    reference: Reference,
    latest: bool,
}

type Addresses = BTreeMap<u64, BTreeMap<u64, Owner>>;

pub(super) fn survey(
    index: &Index,
    captured: &Captured,
    findings: &mut Findings,
) -> Result<PhysicalSurvey> {
    let mut result = PhysicalSurvey::default();
    let mut expected = collect_owners(index, findings, &mut result);
    for file in &captured.segments {
        let mut expected = expected.remove(&file.id).unwrap_or_default();
        let segment = inspect_segment(captured, file, &mut expected, findings);
        for (&offset, owner) in &expected {
            missing(findings, file.id, offset, owner);
        }
        result.segments.push(segment);
    }
    for (id, absent) in &expected {
        for (&offset, owner) in absent {
            missing(findings, *id, offset, owner);
        }
    }
    Ok(result)
}

fn collect_owners(index: &Index, findings: &mut Findings, survey: &mut PhysicalSurvey) -> Addresses {
    let mut addresses = Addresses::new();
    for row in index.rows() {
        let Some(reference) = row.version.reference else { continue };
        let latest = index.visible(&row.key, index.sequence()) == Some(row.version.clone());
        if latest {
            survey.live_values += 1;
        } else {
            survey.retained_values += 1;
        }
        match addresses.entry(reference.segment).or_default().entry(reference.offset) {
            Entry::Vacant(entry) => {
                entry.insert(Owner { row, reference, latest });
            }
            Entry::Occupied(entry) => {
                findings.push(FindingKind::AliasedReference, Some(reference.segment), reference.offset, || {
                    format!("versions {} and {} refer to this frame", entry.get().row.version.sequence, row.version.sequence)
                });
            }
        }
    }
    addresses
}

fn inspect_segment(
    captured: &Captured,
    file: &SegmentInfo,
    expected: &mut BTreeMap<u64, Owner>,
    findings: &mut Findings,
) -> SegmentAudit {
    let mut result = SegmentAudit {
        segment: file.id,
        file_bytes: file.bytes,
        ..SegmentAudit::default()
    };
    let scanned = captured.walk_segment(file.id, |position, end, reference, key, version| {
        result.scanned_to = end;
        match expected.remove(&position) {
            Some(owner) if owner.reference == reference && owner.row.key == key && owner.row.version.sequence == version => {
                if owner.latest {
                    result.active_records += 1;
                } else {
                    result.retained_records += 1;
                }
            }
            Some(owner) => {
                findings.push(FindingKind::WrongReferenceOwner, Some(file.id), position, || {
                    format!("expected version {}, record contains version {version}", owner.row.version.sequence)
                });
            }
            None => {
                result.unindexed_records += 1;
                result.unindexed_record_bytes += end - position;
            }
        }
        Ok(())
    });
    match scanned {
        Ok((end, true)) => {
            result.scanned_to = end;
            result.complete = true;
        }
        Ok((end, false)) => {
            result.scanned_to = end;
            findings.push(FindingKind::IncompleteSegmentTail, Some(file.id), end, || {
                format!("{} incomplete bytes", file.bytes.saturating_sub(end))
            });
        }
        Err(error) => {
            findings.push(FindingKind::InvalidSegment, Some(file.id), result.scanned_to, || error.to_string());
        }
    }
    result
}

fn missing(findings: &mut Findings, segment: u64, offset: u64, owner: &Owner) {
    findings.push(FindingKind::MissingReference, Some(segment), offset, || {
        format!("indexed version {} refers to a missing frame", owner.row.version.sequence)
    });
}
