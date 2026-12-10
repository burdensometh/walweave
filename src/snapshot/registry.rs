use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use crate::{Error, Result};

pub(crate) const MAX_SNAPSHOTS: usize = 4096;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub token: u64,
    pub sequence: u64,
    /// Present when the read point was saved under a durable name.
    pub name: Option<Vec<u8>>,
}

#[derive(Debug)]
struct Lease {
    sequence: u64,
    started: Instant,
    name: Option<Vec<u8>>,
}

/// Live read points plus the mapping from durable names to their leases.
/// Tokens are local to a running server; durable names are how a read point
/// survives a reopen.
#[derive(Debug)]
pub(super) struct Registry {
    next: u64,
    open: BTreeMap<u64, Lease>,
    names: BTreeMap<Vec<u8>, u64>,
}

impl Default for Registry {
    fn default() -> Self {
        Self { next: 1, open: BTreeMap::new(), names: BTreeMap::new() }
    }
}

impl Registry {
    /// Rebuild from persisted `(name, sequence)` entries. Every restored point
    /// receives a fresh local token because old tokens do not outlive a server.
    pub(super) fn restored(entries: Vec<(Vec<u8>, u64)>) -> Result<Self> {
        let mut registry = Self::default();
        for (name, sequence) in entries {
            if registry.names.contains_key(&name) {
                return Err(Error::corrupt("duplicate saved read point name"));
            }
            let token = registry.take_token()?;
            registry.open.insert(
                token,
                Lease { sequence, started: Instant::now(), name: Some(name.clone()) },
            );
            registry.names.insert(name, token);
        }
        Ok(registry)
    }

    fn take_token(&mut self) -> Result<u64> {
        if self.open.len() >= MAX_SNAPSHOTS {
            return Err(Error::limit("snapshot limit reached"));
        }
        let token = self.next;
        self.next = token.checked_add(1).ok_or_else(|| Error::limit("snapshot token exhausted"))?;
        Ok(token)
    }

    pub(super) fn open(&mut self, sequence: u64) -> Result<Snapshot> {
        let token = self.take_token()?;
        self.open.insert(token, Lease { sequence, started: Instant::now(), name: None });
        Ok(Snapshot { token, sequence, name: None })
    }

    /// Reject a duplicate name without disturbing the existing lease.
    pub(super) fn check_new_name(&self, name: &[u8]) -> Result<()> {
        if self.open.len() >= MAX_SNAPSHOTS {
            return Err(Error::limit("snapshot limit reached"));
        }
        if self.names.contains_key(name) {
            return Err(Error::Conflict(format!(
                "read point {} is already saved",
                display_name(name)
            )));
        }
        self.next
            .checked_add(1)
            .ok_or_else(|| Error::limit("snapshot token exhausted"))?;
        Ok(())
    }

    /// Install a named lease once the name has been persisted.
    pub(super) fn save(&mut self, name: &[u8], sequence: u64) -> Result<Snapshot> {
        let token = self.take_token()?;
        self.open.insert(
            token,
            Lease { sequence, started: Instant::now(), name: Some(name.to_vec()) },
        );
        self.names.insert(name.to_vec(), token);
        Ok(Snapshot { token, sequence, name: Some(name.to_vec()) })
    }

    pub(super) fn has_name(&self, name: &[u8]) -> bool {
        self.names.contains_key(name)
    }

    pub(super) fn resolve(&self, token: u64) -> Result<u64> {
        let lease = self
            .open
            .get(&token)
            .ok_or_else(|| Error::Missing(format!("snapshot {token} is not open")))?;
        Ok(lease.sequence)
    }

    pub(super) fn token_for_name(&self, name: &[u8]) -> Result<u64> {
        self.names
            .get(name)
            .copied()
            .ok_or_else(|| Error::Missing(format!("read point {} is not saved", display_name(name))))
    }

    pub(super) fn name_for_token(&self, token: u64) -> Result<Option<Vec<u8>>> {
        let lease = self
            .open
            .get(&token)
            .ok_or_else(|| Error::Missing(format!("snapshot {token} is not open")))?;
        Ok(lease.name.clone())
    }

    /// Remove a lease. A durable name is dropped only by the caller after the
    /// new catalogue is persisted.
    pub(super) fn close(&mut self, token: u64) -> Result<()> {
        let lease = self
            .open
            .remove(&token)
            .ok_or_else(|| Error::Missing(format!("snapshot {token} is not open")))?;
        if let Some(name) = lease.name {
            self.names.remove(&name);
        }
        Ok(())
    }

    pub(super) fn release_name(&mut self, name: &[u8]) -> Result<()> {
        let token = self
            .names
            .get(name)
            .copied()
            .ok_or_else(|| Error::Missing(format!("read point {} is not saved", display_name(name))))?;
        if !self.open.contains_key(&token) {
            return Err(Error::corrupt("saved read point has no lease"));
        }
        self.names.remove(name);
        self.open.remove(&token);
        Ok(())
    }

    pub(super) fn named_entries(&self) -> Vec<(Vec<u8>, u64)> {
        self.names
            .iter()
            .filter_map(|(name, token)| {
                self.open.get(token).map(|lease| (name.clone(), lease.sequence))
            })
            .collect()
    }

    pub(super) fn named_entries_excluding(&self, exclude: &[u8]) -> Vec<(Vec<u8>, u64)> {
        self.names
            .iter()
            .filter(|(name, _)| name.as_slice() != exclude)
            .filter_map(|(name, token)| {
                self.open.get(token).map(|lease| (name.clone(), lease.sequence))
            })
            .collect()
    }

    pub(super) fn sequences(&self) -> BTreeSet<u64> {
        self.open.values().map(|lease| lease.sequence).collect()
    }

    pub(super) fn list(&self) -> Vec<Snapshot> {
        self.open
            .iter()
            .map(|(&token, lease)| Snapshot {
                token,
                sequence: lease.sequence,
                name: lease.name.clone(),
            })
            .collect()
    }

    pub(super) fn oldest_age(&self) -> Duration {
        self.open
            .first_key_value()
            .map_or(Duration::ZERO, |(_, lease)| lease.started.elapsed())
    }
}

pub(crate) fn display_name(name: &[u8]) -> String {
    String::from_utf8_lossy(name).into_owned()
}
