//! Read-only salvage entry point for stores with damaged value records.
//!
//! Unlike the operational open path, salvage never aborts because one
//! committed value cannot be read. It reconstructs the same logical index the
//! server would (catalog runs plus journal replay), then classifies every
//! requested key individually. Nothing here opens a file for writing, creates
//! a file, truncates a journal tail or removes data; the shared directory lock
//! also blocks salvage while the writer holds the store.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use crate::index::{DiskIndex, Index, Version};
use crate::value::{ReadFault, Reference, Segments};
use crate::wal::Journal;
use crate::{validate_key, Result};

use super::audit::acquire_reader_lock;

/// Physical state of a key's committed value, as observable without writing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SalvageStatus {
    /// The key has no committed version at the current sequence.
    Absent,
    /// The newest committed version is a deletion marker.
    Deleted,
    /// The value frame passed every identity and checksum check.
    Healthy,
    /// The segment file named by the committed reference is absent.
    MissingFile,
    /// A frame exists but its checksum, owner, version or size does not match
    /// the committed reference.
    IdentityMismatch,
    /// The segment or frame cannot be decoded (header, truncation, frame
    /// checksum or record encoding).
    Unreadable,
}

impl SalvageStatus {
    pub fn name(self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::Deleted => "deleted",
            Self::Healthy => "healthy",
            Self::MissingFile => "missing-file",
            Self::IdentityMismatch => "identity-mismatch",
            Self::Unreadable => "unreadable",
        }
    }

    fn from_fault(fault: &ReadFault) -> Self {
        match fault {
            ReadFault::MissingFile { .. } => Self::MissingFile,
            ReadFault::IdentityMismatch { .. } => Self::IdentityMismatch,
            ReadFault::Unreadable { .. } => Self::Unreadable,
        }
    }

    /// True when the status reports a physical read failure rather than a
    /// normal logical state.
    pub fn is_fault(self) -> bool {
        matches!(
            self,
            Self::MissingFile | Self::IdentityMismatch | Self::Unreadable
        )
    }
}

/// One salvage verdict for a single key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SalvageEntry {
    pub key: Vec<u8>,
    pub sequence: u64,
    pub status: SalvageStatus,
    /// Committed physical reference for the newest version. Present for every
    /// status except `Absent` and `Deleted`.
    pub reference: Option<Reference>,
    /// Decoded payload. Only populated when the frame verifies as `Healthy`.
    pub bytes: Option<Vec<u8>>,
    /// Machine-classified physical failure, kept separate from any generic I/O
    /// error raised while the store itself is being opened.
    pub fault: Option<ReadFault>,
}

/// Aggregate counters for a full salvage scan.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SalvageCounters {
    pub keys: usize,
    pub healthy: usize,
    pub deleted: usize,
    pub missing_file: usize,
    pub identity_mismatch: usize,
    pub unreadable: usize,
}

impl SalvageCounters {
    fn record(&mut self, status: SalvageStatus) {
        self.keys += 1;
        match status {
            SalvageStatus::Healthy => self.healthy += 1,
            SalvageStatus::Deleted => self.deleted += 1,
            SalvageStatus::MissingFile => self.missing_file += 1,
            SalvageStatus::IdentityMismatch => self.identity_mismatch += 1,
            SalvageStatus::Unreadable => self.unreadable += 1,
            SalvageStatus::Absent => {}
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SalvageReport {
    pub sequence: u64,
    pub entries: Vec<SalvageEntry>,
    pub counters: SalvageCounters,
}

/// Result of looking up one key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SalvageKey {
    pub sequence: u64,
    pub entry: SalvageEntry,
}

/// A shared, strictly read-only view over a store for salvage reads.
pub struct SalvageStore {
    root: PathBuf,
    index: Index,
    values_directory: PathBuf,
    _lock: File,
}

impl SalvageStore {
    /// Open the store read-only.
    ///
    /// The catalog, index runs and journal are read exactly as for offline
    /// audit; a torn journal tail is reported through the catalog watermarks
    /// and never truncated. Reconstructing the logical index still requires
    /// sound metadata, so catalog or journal corruption rejects the open just
    /// as it does for audit. Individual value records are not probed here.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let root = fs::canonicalize(path.as_ref())?;
        let lock = acquire_reader_lock(&root)?;
        let disk = DiskIndex::open_existing(root.join("index"))?;
        let mut journal = Journal::open_read_only(&root.join("journal.wal"))?;
        let segments = Segments::open_existing(root.join("values"))?;
        let catalog = disk.catalog();
        let mut index = disk.load()?;
        journal.replay(catalog.wal_offset, catalog.txid, |entry| {
            index.apply(entry.operation)
        })?;
        Ok(Self {
            root,
            index,
            values_directory: segments.directory().to_owned(),
            _lock: lock,
        })
    }

    pub fn sequence(&self) -> u64 {
        self.index.sequence()
    }

    /// Canonicalized store directory this salvage view reads from.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Look up one key and physically verify its newest committed version.
    /// A damaged value record produces a classified entry, never an error:
    /// missing segment files and identity mismatches remain distinguishable.
    pub fn key(&self, key: &[u8]) -> Result<SalvageKey> {
        validate_key(key)?;
        let sequence = self.index.sequence();
        let entry = self.classify(key, self.index.visible(key, sequence), sequence)?;
        Ok(SalvageKey { sequence, entry })
    }

    /// Verdict for every committed key in byte order, tombstones included.
    /// One unreadable record never stops the remaining keys from being read.
    pub fn scan(&self) -> Result<SalvageReport> {
        let sequence = self.index.sequence();
        let mut entries = Vec::new();
        let mut counters = SalvageCounters::default();
        for row in self.index.latest_rows() {
            let entry = self.classify(&row.key, Some(row.version), sequence)?;
            counters.record(entry.status);
            entries.push(entry);
        }
        Ok(SalvageReport { sequence, entries, counters })
    }

    fn classify(
        &self,
        key: &[u8],
        visible: Option<Version>,
        sequence: u64,
    ) -> Result<SalvageEntry> {
        let Some(version) = visible else {
            return Ok(SalvageEntry {
                key: key.to_vec(),
                sequence,
                status: SalvageStatus::Absent,
                reference: None,
                bytes: None,
                fault: None,
            });
        };
        let Some(reference) = version.reference else {
            return Ok(SalvageEntry {
                key: key.to_vec(),
                sequence: version.sequence,
                status: SalvageStatus::Deleted,
                reference: None,
                bytes: None,
                fault: None,
            });
        };
        match Segments::probe_at(&self.values_directory, reference, key, version.sequence) {
            Ok(bytes) => Ok(SalvageEntry {
                key: key.to_vec(),
                sequence: version.sequence,
                status: SalvageStatus::Healthy,
                reference: Some(reference),
                bytes: Some(bytes),
                fault: None,
            }),
            Err(fault) => Ok(SalvageEntry {
                key: key.to_vec(),
                sequence: version.sequence,
                status: SalvageStatus::from_fault(&fault),
                reference: Some(reference),
                bytes: None,
                fault: Some(fault),
            }),
        }
    }
}

/// Convenience wrapper for a single read-only key lookup.
pub fn salvage_key(path: impl AsRef<Path>, key: &[u8]) -> Result<SalvageKey> {
    SalvageStore::open(path)?.key(key)
}

/// Convenience wrapper for a full read-only scan.
pub fn salvage_scan(path: impl AsRef<Path>) -> Result<SalvageReport> {
    SalvageStore::open(path)?.scan()
}
