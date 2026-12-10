use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use crate::index::{Index, IndexStats, Row, Version};
use crate::value::Segments;
use crate::{validate_key, Error, Result};

use super::points::Points;
use super::registry::{Registry, Snapshot};

pub const MAX_SCAN_ITEMS: usize = 1024;
pub const MAX_SCAN_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadRequest {
    #[default]
    Latest,
    Snapshot(u64),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ValueStatus {
    Absent,
    Deleted { version: u64 },
    Present { version: u64, bytes: Vec<u8> },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadEntry {
    pub key: Vec<u8>,
    pub version: u64,
    pub bytes: Vec<u8>,
}

/// Point results in request order, all resolved at the same read sequence.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MultiRead {
    pub sequence: u64,
    pub values: Vec<ValueStatus>,
}

#[derive(Clone, Debug)]
pub struct ScanRequest {
    pub view: ReadRequest,
    pub start: Option<Vec<u8>>,
    pub end: Option<Vec<u8>>,
    pub limit: usize,
}

pub(crate) struct ViewIndex {
    pub(crate) state: RwLock<State>,
    files: RwLock<()>,
    points: Points,
}

pub(crate) struct State {
    pub(crate) index: Index,
    leases: Registry,
}

impl State {
    pub(crate) fn views(&self) -> BTreeSet<u64> {
        self.leases.sequences()
    }

    fn sequence(&self, request: ReadRequest) -> Result<u64> {
        match request {
            ReadRequest::Latest => Ok(self.index.sequence()),
            ReadRequest::Snapshot(token) => self.leases.resolve(token),
        }
    }
}

impl ViewIndex {
    pub(crate) fn new(index: Index, points: Points, saved: Vec<(Vec<u8>, u64)>) -> Result<Self> {
        Ok(Self {
            state: RwLock::new(State { index, leases: Registry::restored(saved)? }),
            files: RwLock::new(()),
            points,
        })
    }

    pub(crate) fn read(&self) -> Result<RwLockReadGuard<'_, State>> {
        self.state.read().map_err(|_| Error::Unavailable("view state lock failed".into()))
    }

    pub(crate) fn write(&self) -> Result<RwLockWriteGuard<'_, State>> {
        self.state.write().map_err(|_| Error::Unavailable("view state lock failed".into()))
    }

    fn protect(&self) -> Result<RwLockReadGuard<'_, ()>> {
        self.files.read().map_err(|_| Error::Unavailable("file protection lock failed".into()))
    }

    pub(crate) fn retire(&self) -> Result<RwLockWriteGuard<'_, ()>> {
        self.files.write().map_err(|_| Error::Unavailable("file protection lock failed".into()))
    }

    pub(crate) fn open(&self) -> Result<Snapshot> {
        let mut state = self.write()?;
        let sequence = state.index.sequence();
        state.leases.open(sequence)
    }

    /// Save the current sequence under a durable name. The name becomes
    /// readable only after the catalogue is synced, so a crash never leaves a
    /// name that the store cannot honour.
    pub(crate) fn save_named(&self, name: &[u8]) -> Result<Snapshot> {
        super::validate_name(name)?;
        let mut state = self.write()?;
        state.leases.check_new_name(name)?;
        let sequence = state.index.sequence();
        let mut entries = state.leases.named_entries();
        entries.push((name.to_vec(), sequence));
        self.points.persist(&entries)?;
        state.leases.save(name, sequence)
    }

    pub(crate) fn close(&self, token: u64) -> Result<()> {
        let mut state = self.write()?;
        let Some(name) = state.leases.name_for_token(token)? else {
            return state.leases.close(token);
        };
        let remaining = state.leases.named_entries_excluding(&name);
        self.points.persist(&remaining)?;
        state.leases.close(token)
    }

    /// Release a durable name. Once persisted, the name can no longer be
    /// resolved, even after a restart.
    pub(crate) fn release(&self, name: &[u8]) -> Result<()> {
        super::validate_name(name)?;
        let mut state = self.write()?;
        if !state.leases.has_name(name) {
            return Err(Error::Missing(format!(
                "read point {} is not saved",
                String::from_utf8_lossy(name)
            )));
        }
        let remaining = state.leases.named_entries_excluding(name);
        self.points.persist(&remaining)?;
        state.leases.release_name(name)
    }

    pub(crate) fn leases(&self) -> Result<Vec<Snapshot>> {
        Ok(self.read()?.leases.list())
    }

    /// Local token currently bound to a durable name.
    pub(crate) fn token_for_name(&self, name: &[u8]) -> Result<u64> {
        self.read()?.leases.token_for_name(name)
    }

    pub(crate) fn stats(&self) -> Result<(IndexStats, usize, Duration)> {
        let state = self.read()?;
        Ok((state.index.stats(), state.leases.list().len(), state.leases.oldest_age()))
    }

    pub(crate) fn get(&self, directory: &Path, request: ReadRequest, key: &[u8]) -> Result<ValueStatus> {
        validate_key(key)?;
        let _files = self.protect()?;
        let version = {
            let state = self.read()?;
            state.index.visible(key, state.sequence(request)?)
        };
        Self::read_version(directory, key, version)
    }

    fn read_version(directory: &Path, key: &[u8], version: Option<Version>) -> Result<ValueStatus> {
        match version {
            None => Ok(ValueStatus::Absent),
            Some(Version { sequence, reference: None }) => Ok(ValueStatus::Deleted { version: sequence }),
            Some(Version { sequence, reference: Some(reference) }) => {
                let bytes = Segments::read_at(directory, reference, key, sequence)?;
                Ok(ValueStatus::Present { version: sequence, bytes })
            }
        }
    }

    pub(crate) fn multi_get(
        &self,
        directory: &Path,
        request: ReadRequest,
        keys: &[Vec<u8>],
    ) -> Result<MultiRead> {
        if !(1..=MAX_SCAN_ITEMS).contains(&keys.len()) {
            return Err(Error::invalid("multi-get requires 1..1024 keys"));
        }
        for key in keys {
            validate_key(key)?;
        }

        // Capture references together while permitting later commits to advance.
        // The file guard covers the entire batch, including error paths.
        let _files = self.protect()?;
        let (sequence, versions) = self.capture_many(request, keys)?;
        Self::check_read_budget(&versions)?;
        let mut values = Vec::with_capacity(keys.len());
        for (key, version) in keys.iter().zip(versions) {
            values.push(Self::read_version(directory, key, version)?);
        }
        Ok(MultiRead { sequence, values })
    }

    fn capture_many(
        &self,
        request: ReadRequest,
        keys: &[Vec<u8>],
    ) -> Result<(u64, Vec<Option<Version>>)> {
        let state = self.read()?;
        let sequence = state.sequence(request)?;
        let versions = keys
            .iter()
            .map(|key| state.index.visible(key, sequence))
            .collect();
        Ok((sequence, versions))
    }

    fn check_read_budget(versions: &[Option<Version>]) -> Result<()> {
        let mut total = 0;
        for version in versions.iter().flatten() {
            if let Some(reference) = version.reference {
                total += reference.size as usize;
                if total > MAX_SCAN_BYTES {
                    return Err(Error::limit("multi-get exceeds 16 MiB; request fewer keys"));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn scan(&self, directory: &Path, request: ScanRequest) -> Result<Vec<ReadEntry>> {
        if request.limit == 0 || request.limit > MAX_SCAN_ITEMS {
            return Err(Error::invalid("scan limit must be 1..1024"));
        }
        if let Some(start) = &request.start {
            validate_key(start)?;
        }
        if let Some(end) = &request.end {
            validate_key(end)?;
        }
        if let (Some(start), Some(end)) = (&request.start, &request.end) {
            if start > end {
                return Err(Error::invalid("scan end precedes start"));
            }
        }

        let _files = self.protect()?;
        let rows = {
            let state = self.read()?;
            let sequence = state.sequence(request.view)?;
            state.index.scan(request.start.as_deref(), request.end.as_deref(), sequence, request.limit)
        };
        let mut bytes = 0;
        for row in &rows {
            bytes += row.key.len() + row.version.reference.unwrap().size as usize;
            if bytes > MAX_SCAN_BYTES {
                return Err(Error::limit("scan exceeds 16 MiB; narrow the range or limit"));
            }
        }
        rows.into_iter().map(|row| Self::read_row(directory, row)).collect()
    }

    fn read_row(directory: &Path, row: Row) -> Result<ReadEntry> {
        let reference = row.version.reference.expect("scan filters out tombstones");
        let version = row.version.sequence;
        let bytes = Segments::read_at(directory, reference, &row.key, version)?;
        Ok(ReadEntry { key: row.key, version, bytes })
    }

    pub(crate) fn history(&self, request: ReadRequest, key: &[u8], limit: usize) -> Result<Vec<Version>> {
        validate_key(key)?;
        if limit == 0 || limit > MAX_SCAN_ITEMS {
            return Err(Error::invalid("history limit must be 1..1024"));
        }
        let state = self.read()?;
        Ok(state.index.history(key, state.sequence(request)?, limit))
    }
}
