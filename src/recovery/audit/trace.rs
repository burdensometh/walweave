use std::collections::VecDeque;
use std::path::Path;

use crate::index::{DiskIndex, Version};
use crate::value::{Reference, Segments};
use crate::wal::{Journal, Operation, WAL_HEADER_BYTES};
use crate::{validate_key, Error, Result};

use super::acquire_reader_lock;

/// Physical locations where a key appears in the catalog or journal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VersionSource {
    Run(u64),
    Commit(u64),
    Relocation(u64),
}

impl VersionSource {
    pub fn id(self) -> u64 {
        match self {
            Self::Run(id) | Self::Commit(id) | Self::Relocation(id) => id,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Run(_) => "run",
            Self::Commit(_) => "commit",
            Self::Relocation(_) => "relocation",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReferenceState {
    Tombstone,
    Readable,
    Invalid,
    Historical,
}

impl ReferenceState {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tombstone => "tombstone",
            Self::Readable => "readable",
            Self::Invalid => "invalid",
            Self::Historical => "historical",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TraceRow {
    pub source: VersionSource,
    pub version: u64,
    pub reference: Option<Reference>,
    pub replaced: Option<Reference>,
    pub checkpointed: bool,
    pub reference_state: ReferenceState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyTrace {
    pub sequence: u64,
    pub key: Vec<u8>,
    pub visible: Option<Version>,
    pub rows: Vec<TraceRow>,
    pub omitted: usize,
}

struct TraceBuffer {
    limit: usize,
    items: VecDeque<TraceRow>,
    omitted: usize,
}

impl TraceBuffer {
    fn new(limit: usize) -> Self {
        Self { limit, items: VecDeque::with_capacity(limit), omitted: 0 }
    }

    fn push(&mut self, row: TraceRow) {
        if self.items.len() == self.limit {
            self.items.pop_front();
            self.omitted += 1;
        }
        self.items.push_back(row);
    }
}

pub fn trace_key(path: impl AsRef<Path>, key: &[u8], limit: usize) -> Result<KeyTrace> {
    validate_key(key)?;
    if !(1..=4096).contains(&limit) {
        return Err(Error::invalid("trace limit must be 1..4096"));
    }
    let root = std::fs::canonicalize(path)?;
    let lock = acquire_reader_lock(&root)?;
    let disk = DiskIndex::open_existing(root.join("index"))?;
    let mut journal = Journal::open_read_only(&root.join("journal.wal"))?;
    let values = Segments::open_existing(root.join("values"))?;
    let mut output = TraceBuffer::new(limit);
    collect_runs(&disk, key, &mut output)?;

    let catalog = disk.catalog();
    let mut index = disk.load()?;
    journal.replay(catalog.wal_offset, catalog.txid, |entry| index.apply(entry.operation))?;
    collect_journal(&mut journal, catalog.wal_offset, key, &mut output)?;

    let versions = index.history(key, index.sequence(), usize::MAX);
    let reachable = versions
        .iter()
        .map(|version| (version.sequence, version.reference))
        .collect::<std::collections::BTreeMap<_, _>>();
    for row in &mut output.items {
        let Some(reference) = row.reference else { continue };
        if reachable.get(&row.version) != Some(&Some(reference)) {
            row.reference_state = ReferenceState::Historical;
            continue;
        }
        row.reference_state = match Segments::read_at(values.directory(), reference, key, row.version) {
            Ok(_) => ReferenceState::Readable,
            Err(_) => ReferenceState::Invalid,
        };
    }
    drop(lock);
    Ok(KeyTrace {
        sequence: index.sequence(),
        key: key.to_vec(),
        visible: versions.into_iter().next(),
        rows: output.items.into_iter().collect(),
        omitted: output.omitted,
    })
}

fn collect_runs(disk: &DiskIndex, key: &[u8], output: &mut TraceBuffer) -> Result<()> {
    disk.visit(|run, row| {
        if row.key.as_slice() == key {
            output.push(TraceRow {
                source: VersionSource::Run(run.id),
                version: row.version.sequence,
                reference: row.version.reference,
                replaced: None,
                checkpointed: true,
                reference_state: state(row.version.reference),
            });
        }
        Ok(())
    })
}

fn collect_journal(
    journal: &mut Journal,
    checkpoint_offset: u64,
    key: &[u8],
    output: &mut TraceBuffer,
) -> Result<()> {
    journal.visit(WAL_HEADER_BYTES, 0, |entry, _, end| {
        let checkpointed = end <= checkpoint_offset;
        match entry.operation {
            Operation::Commit { sequence, changes } | Operation::BulkCommit { sequence, changes } => {
                for change in changes.into_iter().filter(|change| change.key.as_slice() == key) {
                    output.push(TraceRow {
                        source: VersionSource::Commit(entry.txid),
                        version: sequence,
                        reference: change.new,
                        replaced: None,
                        checkpointed,
                        reference_state: state(change.new),
                    });
                }
            }
            Operation::Move { changes } => {
                for change in changes.into_iter().filter(|change| change.key.as_slice() == key) {
                    output.push(TraceRow {
                        source: VersionSource::Relocation(entry.txid),
                        version: change.version,
                        reference: Some(change.new),
                        replaced: Some(change.old),
                        checkpointed,
                        reference_state: ReferenceState::Historical,
                    });
                }
            }
        }
        Ok(())
    })?;
    Ok(())
}

fn state(reference: Option<Reference>) -> ReferenceState {
    if reference.is_none() {
        ReferenceState::Tombstone
    } else {
        ReferenceState::Historical
    }
}
