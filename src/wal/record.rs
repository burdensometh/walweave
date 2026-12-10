use std::collections::BTreeSet;

use crate::codec::{Decoder, Encoder};
use crate::value::Reference;
use crate::{Error, Result, MAX_INGEST_MUTATIONS, MAX_KEY_BYTES, MAX_MUTATIONS};

const USER_COMMIT: u8 = 1;
const RELOCATION: u8 = 2;
const BULK_COMMIT: u8 = 3;
pub(super) const RECORD_MAGIC: [u8; 4] = *b"WWL1";
// A bulk load journals only key/reference pairs, but may carry far more than
// an interactive batch. 600 bytes covers the largest possible change.
pub(super) const MAX_WAL_PAYLOAD: usize = 600 * MAX_INGEST_MUTATIONS + 64;

#[derive(Clone, Debug)]
pub(crate) struct CommitChange {
    pub(crate) key: Vec<u8>,
    pub(crate) new: Option<Reference>,
}

#[derive(Clone, Debug)]
pub(crate) struct MoveChange {
    pub(crate) key: Vec<u8>,
    pub(crate) version: u64,
    pub(crate) old: Reference,
    pub(crate) new: Reference,
}

#[derive(Clone, Debug)]
pub(crate) enum Operation {
    Commit {
        sequence: u64,
        changes: Vec<CommitChange>,
    },
    Move {
        changes: Vec<MoveChange>,
    },
    /// One atomic bulk load. `changes` are in strictly ascending key order.
    BulkCommit {
        sequence: u64,
        changes: Vec<CommitChange>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct Entry {
    pub(crate) txid: u64,
    pub(crate) operation: Operation,
}

impl Entry {
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut output = Encoder::new(64);
        output.u64(self.txid);
        match &self.operation {
            Operation::Commit { sequence, changes } => {
                output.byte(USER_COMMIT);
                output.u64(*sequence);
                put_count(&mut output, changes.len())?;
                for change in changes {
                    output.sized(&change.key)?;
                    if let Some(reference) = change.new {
                        output.byte(1);
                        reference.encode(&mut output);
                    } else {
                        output.byte(0);
                    }
                }
            }
            Operation::Move { changes } => {
                output.byte(RELOCATION);
                put_count(&mut output, changes.len())?;
                for change in changes {
                    output.sized(&change.key)?;
                    output.u64(change.version);
                    change.old.encode(&mut output);
                    change.new.encode(&mut output);
                }
            }
            Operation::BulkCommit { sequence, changes } => {
                output.byte(BULK_COMMIT);
                output.u64(*sequence);
                put_bulk_count(&mut output, changes.len())?;
                for change in changes {
                    output.sized(&change.key)?;
                    if let Some(reference) = change.new {
                        output.byte(1);
                        reference.encode(&mut output);
                    } else {
                        output.byte(0);
                    }
                }
            }
        }
        Ok(output.finish())
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes, "journal transaction");
        let txid = input.u64()?;
        if txid == 0 {
            return Err(Error::corrupt("transaction id is zero"));
        }
        let operation = match input.byte()? {
            USER_COMMIT => decode_commit(&mut input)?,
            RELOCATION => decode_moves(&mut input)?,
            BULK_COMMIT => decode_bulk_commit(&mut input)?,
            _ => return Err(Error::corrupt("unknown transaction kind")),
        };
        input.done()?;
        Ok(Self { txid, operation })
    }
}

fn put_count(output: &mut Encoder, count: usize) -> Result<()> {
    if count == 0 || count > MAX_MUTATIONS {
        return Err(Error::invalid("transaction needs 1..1024 records"));
    }
    output.u32(count as u32);
    Ok(())
}

fn get_count(input: &mut Decoder<'_>) -> Result<usize> {
    let count = input.u32()? as usize;
    if count == 0 || count > MAX_MUTATIONS {
        return Err(Error::corrupt("invalid journal batch count"));
    }
    Ok(count)
}

fn put_bulk_count(output: &mut Encoder, count: usize) -> Result<()> {
    if count == 0 || count > MAX_INGEST_MUTATIONS {
        return Err(Error::invalid("bulk transaction needs 1..262144 records"));
    }
    output.u32(count as u32);
    Ok(())
}

fn get_bulk_count(input: &mut Decoder<'_>) -> Result<usize> {
    let count = input.u32()? as usize;
    if count == 0 || count > MAX_INGEST_MUTATIONS {
        return Err(Error::corrupt("invalid bulk journal count"));
    }
    Ok(count)
}

fn decode_change(input: &mut Decoder<'_>) -> Result<Option<Reference>> {
    match input.byte()? {
        0 => Ok(None),
        1 => Ok(Some(Reference::decode(input)?)),
        _ => Err(Error::corrupt("invalid journal change kind")),
    }
}

fn get_key(input: &mut Decoder<'_>) -> Result<Vec<u8>> {
    let key = input.sized(MAX_KEY_BYTES)?.to_vec();
    if key.is_empty() {
        return Err(Error::corrupt("empty key in journal"));
    }
    Ok(key)
}

fn decode_commit(input: &mut Decoder<'_>) -> Result<Operation> {
    let sequence = input.u64()?;
    if sequence == 0 {
        return Err(Error::corrupt("commit sequence is zero"));
    }
    let count = get_count(input)?;
    let mut keys = BTreeSet::new();
    let mut changes = Vec::with_capacity(count);
    for _ in 0..count {
        let key = get_key(input)?;
        if !keys.insert(key.clone()) {
            return Err(Error::corrupt("duplicate key in commit"));
        }
        let new = decode_change(input)?;
        changes.push(CommitChange { key, new });
    }
    Ok(Operation::Commit { sequence, changes })
}

fn decode_bulk_commit(input: &mut Decoder<'_>) -> Result<Operation> {
    let sequence = input.u64()?;
    if sequence == 0 {
        return Err(Error::corrupt("bulk commit sequence is zero"));
    }
    let count = get_bulk_count(input)?;
    let mut previous: Option<Vec<u8>> = None;
    let mut changes = Vec::with_capacity(count);
    for _ in 0..count {
        let key = get_key(input)?;
        if previous.as_ref().is_some_and(|last| last >= &key) {
            return Err(Error::corrupt("bulk commit keys are not strictly ascending"));
        }
        let new = decode_change(input)?;
        previous = Some(key.clone());
        changes.push(CommitChange { key, new });
    }
    Ok(Operation::BulkCommit { sequence, changes })
}

fn decode_moves(input: &mut Decoder<'_>) -> Result<Operation> {
    let count = get_count(input)?;
    let mut identifiers = BTreeSet::new();
    let mut changes = Vec::with_capacity(count);
    for _ in 0..count {
        let key = get_key(input)?;
        let version = input.u64()?;
        let old = Reference::decode(input)?;
        let new = Reference::decode(input)?;
        if version == 0 || old == new || old.size != new.size || old.checksum != new.checksum {
            return Err(Error::corrupt("invalid journal move"));
        }
        if !identifiers.insert((key.clone(), version)) {
            return Err(Error::corrupt("duplicate version in relocation"));
        }
        changes.push(MoveChange {
            key,
            version,
            old,
            new,
        });
    }
    Ok(Operation::Move { changes })
}
