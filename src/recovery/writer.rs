use std::collections::BTreeSet;

use crate::index::DiskIndex;
use crate::value::Segments;
use crate::wal::{CommitChange, Entry, Journal, Operation};
use crate::{validate_key, validate_value, Error, Mutation, Result, MAX_BATCH_BYTES, MAX_MUTATIONS};

pub(super) struct Writer {
    pub(super) disk: DiskIndex,
    pub(super) journal: Journal,
    pub(super) segments: Segments,
    pub(super) txid: u64,
}

impl Writer {
    pub(super) fn prepare(&mut self, sequence: u64, mutations: Vec<Mutation>) -> Result<Operation> {
        let mut changes = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            let change = match mutation {
                Mutation::Put { key, value } => {
                    let reference = self.segments.append(&key, sequence, &value)?;
                    CommitChange { key, new: Some(reference) }
                }
                Mutation::Delete { key } => CommitChange { key, new: None },
            };
            changes.push(change);
        }
        self.segments.sync_data()?;
        Ok(Operation::Commit { sequence, changes })
    }

    pub(super) fn record(&mut self, operation: Operation) -> Result<Operation> {
        let txid = self.txid.checked_add(1).ok_or_else(|| Error::limit("transaction id exhausted"))?;
        let entry = Entry { txid, operation };
        self.journal.append_and_sync(&entry)?;
        self.txid = txid;
        Ok(entry.operation)
    }
}

pub(super) fn check_batch(mutations: &[Mutation]) -> Result<()> {
    if mutations.is_empty() || mutations.len() > MAX_MUTATIONS {
        return Err(Error::invalid("batch requires 1..1024 mutations"));
    }
    let mut keys = BTreeSet::new();
    let mut bytes = 0;
    for mutation in mutations {
        validate_key(mutation.key())?;
        if !keys.insert(mutation.key()) {
            return Err(Error::invalid("batch contains the same key more than once"));
        }
        if let Mutation::Put { value, .. } = mutation {
            validate_value(value)?;
        }
        bytes += mutation.input_bytes();
        if bytes > MAX_BATCH_BYTES {
            return Err(Error::limit("batch exceeds 32 MiB"));
        }
    }
    Ok(())
}
