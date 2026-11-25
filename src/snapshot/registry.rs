use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use crate::{Error, Result};

pub(super) const MAX_SNAPSHOTS: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub token: u64,
    pub sequence: u64,
}

#[derive(Debug)]
struct Lease {
    sequence: u64,
    started: Instant,
}

pub(super) struct Registry {
    next: u64,
    open: BTreeMap<u64, Lease>,
}

impl Default for Registry {
    fn default() -> Self {
        Self { next: 1, open: BTreeMap::new() }
    }
}

impl Registry {
    pub(super) fn open(&mut self, sequence: u64) -> Result<Snapshot> {
        if self.open.len() >= MAX_SNAPSHOTS {
            return Err(Error::limit("snapshot limit reached"));
        }
        let token = self.next;
        self.next = token.checked_add(1).ok_or_else(|| Error::limit("snapshot token exhausted"))?;
        self.open.insert(token, Lease { sequence, started: Instant::now() });
        Ok(Snapshot { token, sequence })
    }

    pub(super) fn resolve(&self, token: u64) -> Result<u64> {
        let lease = self
            .open
            .get(&token)
            .ok_or_else(|| Error::Missing(format!("snapshot {token} is not open")))?;
        Ok(lease.sequence)
    }

    pub(super) fn close(&mut self, token: u64) -> Result<()> {
        self.open
            .remove(&token)
            .map(|_| ())
            .ok_or_else(|| Error::Missing(format!("snapshot {token} is not open")))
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
            })
            .collect()
    }

    pub(super) fn oldest_age(&self) -> Duration {
        self.open
            .first_key_value()
            .map_or(Duration::ZERO, |(_, lease)| lease.started.elapsed())
    }
}
