use std::collections::BTreeSet;

use crate::codec::{Decoder, Encoder};
use crate::value::Reference;
use crate::{Error, Result, MAX_KEY_BYTES, MAX_MUTATIONS};

const USER_COMMIT: u8 = 1;
const RELOCATION: u8 = 2;
pub(super) const RECORD_MAGIC: [u8; 4] = *b"WWL1";
pub(super) const MAX_WAL_PAYLOAD: usize = 600 * MAX_MUTATIONS + 64;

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
        let new = match input.byte()? {
            0 => None,
            1 => Some(Reference::decode(input)?),
            _ => return Err(Error::corrupt("invalid journal change kind")),
        };
        changes.push(CommitChange { key, new });
    }
    Ok(Operation::Commit { sequence, changes })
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
        // A relocation may re-encode the payload, so the checksums differ;
        // the decoded value length and its version are what must hold.
        if version == 0
            || old == new
            || old.payload_len() != new.payload_len()
            || old.segment == new.segment
        {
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
