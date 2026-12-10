use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use crate::index::{IndexStats, RunInfo, Version};
use crate::snapshot::{MultiRead, ReadEntry, ReadRequest, ScanRequest, Snapshot, ValueStatus, ViewIndex};
use crate::value::{SegmentInfo, SegmentRecord};
use crate::wal::JournalInfo;
use crate::{Error, Mutation, Result};

use super::audit::{audit_captured, capture_store, AuditOptions, AuditReport};
use super::control::{Boundary, Control, StopAt};
use super::health::Health;
use super::startup::{inspect_index, Loaded};
use super::writer::{check_batch, Writer};

pub const MIN_SEGMENT_TARGET: u64 = 4 * 1024;
pub const MAX_SEGMENT_TARGET: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub segment_target: u64,
    pub stop_at: Option<StopAt>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            segment_target: 4 * 1024 * 1024,
            stop_at: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckpointInfo {
    pub generation: u64,
    pub sequence: u64,
    pub runs: usize,
    pub versions_pruned: usize,
    pub obsolete_runs_removed: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoreStats {
    pub index: IndexStats,
    pub catalog_generation: u64,
    pub runs: Vec<RunInfo>,
    pub journal: JournalInfo,
    pub segments: Vec<SegmentInfo>,
    pub active_segment: Option<u64>,
    pub snapshots: usize,
    pub oldest_snapshot_millis: u128,
    pub available: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifyReport {
    pub sequence: u64,
    pub references: usize,
    pub logical_bytes: u64,
    pub allocated_bytes: u64,
}

pub struct Engine {
    root: PathBuf,
    segments_directory: PathBuf,
    pub(super) views: ViewIndex,
    writer: Mutex<Writer>,
    pub(super) control: Control,
    pub(super) health: Health,
    replayed: u64,
    trimmed: u64,
    _directory_lock: File,
}

impl Engine {
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        if !(MIN_SEGMENT_TARGET..=MAX_SEGMENT_TARGET).contains(&options.segment_target) {
            return Err(Error::invalid("segment target must be 4 KiB..64 MiB"));
        }
        let loaded = Loaded::open(path.as_ref(), options.segment_target)?;
        let segments_directory = loaded.segments.directory().to_owned();
        let writer = Writer {
            disk: loaded.disk,
            journal: loaded.journal,
            txid: loaded.replay.last_txid,
            segments: loaded.segments,
        };
        Ok(Self {
            root: loaded.root,
            segments_directory,
            views: ViewIndex::new(loaded.index),
            writer: Mutex::new(writer),
            control: Control::new(options.stop_at),
            health: Health::initial(),
            replayed: loaded.replay.records,
            trimmed: loaded.replay.discarded_tail(),
            _directory_lock: loaded.lock,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(super) fn writer(&self) -> Result<MutexGuard<'_, Writer>> {
        self.writer.lock().map_err(|_| Error::Unavailable("writer lock failed".into()))
    }

    pub fn commit(&self, mutations: Vec<Mutation>) -> Result<u64> {
        check_batch(&mutations)?;
        let mut writer = self.writer()?;
        self.health.ensure()?;
        let sequence = self
            .views.read()?.index.sequence()
            .checked_add(1)
            .ok_or_else(|| Error::limit("commit sequence exhausted"))?;
        self.health.write(|| {
            let operation = writer.prepare(sequence, mutations)?;
            self.control.arrive(Boundary::ValuesSynced);
            let operation = writer.record(operation)?;
            self.control.arrive(Boundary::WalSynced);
            self.views.write()?.index.apply(operation)?;
            Ok(sequence)
        })
    }

    pub fn open_snapshot(&self) -> Result<Snapshot> {
        self.health.ensure()?;
        self.views.open()
    }

    pub fn close_snapshot(&self, token: u64) -> Result<()> {
        self.views.close(token)
    }

    pub fn snapshots(&self) -> Result<Vec<Snapshot>> {
        self.views.leases()
    }

    pub fn get(&self, request: ReadRequest, key: &[u8]) -> Result<ValueStatus> {
        self.health.ensure()?;
        self.views.get(&self.segments_directory, request, key)
    }

    pub fn multi_get(
        &self,
        request: ReadRequest,
        keys: &[Vec<u8>],
    ) -> Result<MultiRead> {
        self.health.ensure()?;
        self.views.multi_get(&self.segments_directory, request, keys)
    }

    pub fn scan(&self, request: ScanRequest) -> Result<Vec<ReadEntry>> {
        self.health.ensure()?;
        self.views.scan(&self.segments_directory, request)
    }

    pub fn history(&self, request: ReadRequest, key: &[u8], limit: usize) -> Result<Vec<Version>> {
        self.health.ensure()?;
        self.views.history(request, key, limit)
    }

    pub fn rotate(&self) -> Result<u64> {
        let mut writer = self.writer()?;
        self.health.write(|| writer.segments.rotate())
    }

    pub fn stats(&self) -> Result<StoreStats> {
        let writer = self.writer()?;
        let catalog = writer.disk.catalog();
        let (index, snapshots, oldest) = self.views.stats()?;
        Ok(StoreStats {
            index,
            catalog_generation: catalog.generation,
            runs: catalog.runs.clone(),
            journal: JournalInfo {
                checkpoint_offset: catalog.wal_offset,
                active_offset: writer.journal.end(),
                last_txid: writer.txid,
                recovered_records: self.replayed,
                recovered_tail_bytes: self.trimmed,
            },
            segments: writer.segments.list()?,
            active_segment: writer.segments.active_id(),
            snapshots,
            oldest_snapshot_millis: oldest.as_millis(),
            available: self.health.available(),
        })
    }

    pub fn inspect_segment(&self, segment: u64, after: u64, limit: usize) -> Result<Vec<SegmentRecord>> {
        let writer = self.writer()?;
        writer.segments.inspect(segment, after, limit)
    }

    pub fn verify(&self) -> Result<VerifyReport> {
        self.health.ensure()?;
        let writer = self.writer()?;
        self.health.ensure()?;
        let state = self.views.read()?;
        let (references, logical_bytes) = inspect_index(&state.index, &self.segments_directory)?;
        let allocated_bytes = writer
            .segments
            .list()?
            .iter()
            .map(|segment| segment.bytes)
            .sum();
        Ok(VerifyReport {
            sequence: state.index.sequence(),
            references,
            logical_bytes,
            allocated_bytes,
        })
    }

    /// Audit one captured state while writes continue.
    ///
    /// The capture opens descriptors under the same writer mutex and file
    /// protection lock that commits, rotations, checkpoints and cleaning take,
    /// so it sees one complete state. Release happens before the scan; later
    /// writes and cleaning then proceed while the audit reads only the held
    /// descriptors and recorded lengths.
    pub fn audit(&self, options: AuditOptions) -> Result<AuditReport> {
        let captured = {
            self.health.ensure()?;
            let writer = self.writer()?;
            let files = self.views.retire()?;
            let captured = capture_store(&self.root)?;
            drop(files);
            drop(writer);
            captured
        };
        audit_captured(&captured, options)
    }
}
