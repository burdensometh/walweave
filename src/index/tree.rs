use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use crate::value::{Reference, ValueIdentity};
use crate::wal::Operation;
use crate::{Error, Result};

type Versions = BTreeMap<u64, Option<Reference>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Version {
    pub sequence: u64,
    pub reference: Option<Reference>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Row {
    pub(crate) key: Vec<u8>,
    pub(crate) version: Version,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IndexStats {
    pub sequence: u64,
    pub keys: usize,
    pub versions: usize,
    pub tombstones: usize,
    pub pending_versions: usize,
}

#[derive(Default)]
pub(crate) struct Index {
    keys: BTreeMap<Vec<u8>, Versions>,
    dirty: BTreeSet<ValueIdentity>,
    sequence: u64,
}

impl Index {
    pub(crate) fn seeded(sequence: u64) -> Self {
        Self {
            sequence,
            ..Self::default()
        }
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(crate) fn restore(&mut self, row: Row) -> Result<()> {
        let version = row.version;
        if version.sequence == 0 || version.sequence > self.sequence {
            return Err(Error::corrupt("index row is beyond checkpoint sequence"));
        }
        let versions = self.keys.entry(row.key).or_default();
        if let Some(older) = versions.insert(version.sequence, version.reference) {
            match (older, version.reference) {
                (Some(previous), Some(next))
                    if previous.size == next.size && previous.checksum == next.checksum => {}
                _ => return Err(Error::corrupt("inconsistent duplicate version across runs")),
            }
        }
        Ok(())
    }

    pub(crate) fn apply(&mut self, operation: Operation) -> Result<()> {
        match operation {
            Operation::Commit { sequence, changes } => {
                if self.sequence.checked_add(1) != Some(sequence) {
                    return Err(Error::corrupt("index commit sequence discontinuity"));
                }
                for change in changes {
                    self.keys
                        .entry(change.key.clone())
                        .or_default()
                        .insert(sequence, change.new);
                    self.dirty
                        .insert(ValueIdentity::new(change.key, sequence));
                }
                self.sequence = sequence;
            }
            Operation::Move { changes } => {
                for change in &changes {
                    let exists = self
                        .keys
                        .get(&change.key)
                        .and_then(|versions| versions.get(&change.version));
                    if exists != Some(&Some(change.old)) {
                        return Err(Error::corrupt(format!(
                            "relocation predecessor mismatch at version {}",
                            change.version
                        )));
                    }
                }
                for change in changes {
                    let slot = self
                        .keys
                        .get_mut(&change.key)
                        .and_then(|versions| versions.get_mut(&change.version))
                        .expect("move predecessor checked");
                    *slot = Some(change.new);
                    self.dirty
                        .insert(ValueIdentity::new(change.key, change.version));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn visible(&self, key: &[u8], view: u64) -> Option<Version> {
        let versions = self.keys.get(key)?;
        Self::at_view(versions, view)
    }

    /// The retained reference for the exact commit version of a key.
    ///
    /// Follow replay addresses commits by their commit sequence, which is also
    /// the logical version assigned to every write in that commit. Returns
    /// `None` when the version was pruned by compaction; `Some(None)` marks a
    /// retained tombstone.
    pub(crate) fn version(&self, key: &[u8], sequence: u64) -> Option<Version> {
        self.keys
            .get(key)?
            .get(&sequence)
            .map(|reference| Version { sequence, reference: *reference })
    }

    fn at_view(versions: &Versions, view: u64) -> Option<Version> {
        versions
            .range(..=view)
            .next_back()
            .map(|(&sequence, &reference)| Version { sequence, reference })
    }

    pub(crate) fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        view: u64,
        limit: usize,
    ) -> Vec<Row> {
        let start = start.map_or(Bound::Unbounded, Bound::Included);
        let end = end.map_or(Bound::Unbounded, Bound::Excluded);
        self.keys
            .range::<[u8], _>((start, end))
            .filter_map(|(key, versions)| {
                let version = Self::at_view(versions, view)?;
                version.reference?;
                Some(Row { key: key.clone(), version })
            })
            .take(limit)
            .collect()
    }

    pub(crate) fn history(&self, key: &[u8], view: u64, limit: usize) -> Vec<Version> {
        let Some(versions) = self.keys.get(key) else {
            return Vec::new();
        };
        versions
            .range(..=view)
            .rev()
            .take(limit)
            .map(|(&sequence, &reference)| Version { sequence, reference })
            .collect()
    }

    pub(crate) fn rows(&self) -> impl Iterator<Item = Row> + '_ {
        self.keys.iter().flat_map(|(key, versions)| {
            versions.iter().map(move |(&sequence, &reference)| Row {
                key: key.clone(),
                version: Version { sequence, reference },
            })
        })
    }

    pub(crate) fn dirty_rows(&self) -> impl Iterator<Item = Row> + '_ {
        self.dirty.iter().map(|identity| Row {
            key: identity.key.clone(),
            version: Version {
                sequence: identity.version,
                reference: self.keys[&identity.key][&identity.version],
            },
        })
    }

    pub(crate) fn clear_dirty(&mut self) {
        self.dirty.clear();
    }

    /// Build the retained index for a checkpoint.
    ///
    /// Snapshot `views` are point-in-time read tokens: for each key they keep
    /// the version visible at each token sequence (and at the current head).
    /// Follow `cursors` are acknowledged replication positions: a follower at
    /// cursor `C` still needs every commit after `C`, so *all* versions with
    /// sequence greater than the slowest cursor are retained. The union over
    /// cursors is therefore the range above the smallest cursor.
    pub(crate) fn compact(&self, views: &BTreeSet<u64>, follow_cursors: &BTreeSet<u64>) -> Self {
        let mut result = Self::seeded(self.sequence);
        let slowest_follow = follow_cursors.iter().copied().min();
        for (key, versions) in &self.keys {
            let mut retained = Versions::new();
            for view in views.iter().copied().chain(std::iter::once(self.sequence)) {
                if let Some(version) = Self::at_view(versions, view) {
                    retained.insert(version.sequence, version.reference);
                }
            }
            if let Some(cursor) = slowest_follow {
                for (&sequence, &reference) in versions.range((Bound::Excluded(cursor), Bound::Unbounded)) {
                    retained.insert(sequence, reference);
                }
            }
            if !retained.is_empty() {
                result.keys.insert(key.clone(), retained);
            }
        }
        result
    }

    pub(crate) fn stats(&self) -> IndexStats {
        let mut stats = IndexStats {
            sequence: self.sequence,
            keys: self.keys.len(),
            pending_versions: self.dirty.len(),
            ..IndexStats::default()
        };
        for versions in self.keys.values() {
            stats.versions += versions.len();
            stats.tombstones += versions.values().filter(|value| value.is_none()).count();
        }
        stats
    }
}
