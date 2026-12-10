use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::index::Version;
use crate::wal::{CommitChange, Operation};
use crate::{validate_key, validate_value, Error, Mutation, Result, MAX_INGEST_BYTES,
            MAX_INGEST_LOADERS, MAX_INGEST_MUTATIONS, MAX_KEY_BYTES, MAX_MUTATIONS,
            MAX_VALUE_BYTES};

use super::control::Boundary;
use super::engine::Engine;
use super::writer::Writer;

const KIND_DELETE: u8 = 0;
const KIND_PUT: u8 = 1;
const STAGE_SUFFIX: &str = ".stage";
const STAGE_HEADER: usize = 1 + 4;

pub(super) const STAGING_DIRECTORY: &str = "staging";

/// Result of opening a bulk load.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IngestOpen {
    pub token: u64,
    pub sequence: u64,
}

/// Staging progress of a bulk load.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IngestProgress {
    pub token: u64,
    pub count: usize,
    pub bytes: usize,
}

/// A committed bulk load: one sequence for the whole batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IngestReport {
    pub token: u64,
    pub sequence: u64,
    pub count: usize,
}

struct Session {
    start_sequence: u64,
    path: PathBuf,
    file: File,
    count: usize,
    bytes: usize,
    last_key: Option<Vec<u8>>,
    failure: Option<Error>,
}

impl Session {
    fn stage(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        let mut header = [0u8; STAGE_HEADER];
        header[0] = if value.is_some() { KIND_PUT } else { KIND_DELETE };
        header[1..5].copy_from_slice(&(key.len() as u32).to_le_bytes());
        self.file.write_all(&header)?;
        self.file.write_all(key)?;
        if let Some(value) = value {
            self.file.write_all(&(value.len() as u32).to_le_bytes())?;
            self.file.write_all(value)?;
        }
        Ok(())
    }

    fn reader(&self) -> Result<BufReader<File>> {
        let mut reader = BufReader::new(self.file.try_clone()?);
        reader.seek(SeekFrom::Start(0))?;
        Ok(reader)
    }

    fn remove(&self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Bulk loads that have begun but have not committed or aborted. Loads are
/// staged in their own files so a load holding many large values does not
/// inflate the running store's memory.
pub(super) struct Sessions {
    directory: PathBuf,
    next: u64,
    open: BTreeMap<u64, Session>,
}

impl Sessions {
    pub(super) fn open(directory: PathBuf) -> Result<Self> {
        if !directory.is_dir() {
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(&directory)?;
        }
        // A load open at the last process exit never reached the journal; its
        // staged values are unreferenced and safe to discard.
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            if entry.file_name().to_str().is_some_and(|name| name.ends_with(STAGE_SUFFIX)) {
                let _ = fs::remove_file(entry.path());
            }
        }
        Ok(Self { directory, next: 1, open: BTreeMap::new() })
    }

    fn begin(&mut self, start_sequence: u64) -> Result<IngestOpen> {
        if self.open.len() >= MAX_INGEST_LOADERS {
            return Err(Error::limit("too many bulk loads are open"));
        }
        let token = self.next;
        self.next = token.checked_add(1).ok_or_else(|| Error::limit("bulk load token exhausted"))?;
        let path = self.directory.join(format!("{token:020}{STAGE_SUFFIX}"));
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let file = crate::codec::open_new(&path)?;
        self.open.insert(token, Session {
            start_sequence,
            path,
            file,
            count: 0,
            bytes: 0,
            last_key: None,
            failure: None,
        });
        Ok(IngestOpen { token, sequence: start_sequence })
    }

    fn add(&mut self, token: u64, mutations: &[Mutation]) -> Result<IngestProgress> {
        let session = self.open.get_mut(&token).ok_or_else(|| missing(token))?;
        if let Some(failure) = &session.failure {
            return Err(repeat(failure));
        }
        if mutations.is_empty() {
            return Err(Error::invalid("bulk load chunk needs at least one record"));
        }
        if mutations.len() > MAX_MUTATIONS {
            return Err(Error::invalid("bulk load chunk exceeds 1024 records"));
        }
        // Validate the whole chunk first: a rejection must leave the staging
        // file exactly as it was.
        let mut bytes = 0usize;
        let mut previous = session.last_key.clone();
        for mutation in mutations {
            let key = mutation.key();
            validate_key(key)?;
            if previous.as_ref().is_some_and(|last| last.as_slice() >= key) {
                return Err(fail(session, Error::invalid("bulk load keys must be strictly ascending and unique")));
            }
            if let Mutation::Put { value, .. } = mutation {
                validate_value(value)?;
            }
            bytes += mutation.input_bytes();
            previous = Some(key.to_vec());
        }
        let count = session.count
            .checked_add(mutations.len())
            .ok_or_else(|| Error::limit("bulk load record count overflow"))?;
        if count > MAX_INGEST_MUTATIONS {
            return Err(fail(session, Error::limit("bulk load exceeds 262144 records")));
        }
        let total = session.bytes
            .checked_add(bytes)
            .ok_or_else(|| Error::limit("bulk load byte count overflow"))?;
        if total > MAX_INGEST_BYTES {
            return Err(fail(session, Error::limit("bulk load exceeds 256 MiB")));
        }
        for mutation in mutations {
            let value = match mutation {
                Mutation::Put { value, .. } => Some(&value[..]),
                Mutation::Delete { .. } => None,
            };
            if let Err(error) = session.stage(mutation.key(), value) {
                return Err(fail(session, error));
            }
        }
        if let Err(error) = session.file.flush() {
            return Err(fail(session, error.into()));
        }
        session.count = count;
        session.bytes = total;
        session.last_key = previous;
        Ok(IngestProgress { token, count, bytes: total })
    }

    fn take(&mut self, token: u64) -> Result<Session> {
        self.open.remove(&token).ok_or_else(|| missing(token))
    }

    fn abort(&mut self, token: u64) -> Result<()> {
        self.open.remove(&token).ok_or_else(|| missing(token))?.remove();
        Ok(())
    }
}

impl Drop for Sessions {
    fn drop(&mut self) {
        for session in self.open.values() {
            session.remove();
        }
    }
}

fn missing(token: u64) -> Error {
    Error::Missing(format!("bulk load {token} is not open"))
}

/// A load that failed validation or storage cannot be repaired in place; keep
/// reporting the first failure until the client aborts it.
fn fail(session: &mut Session, error: Error) -> Error {
    session.failure = Some(repeat(&error));
    error
}

fn repeat(error: &Error) -> Error {
    match error {
        Error::Io(io_error) => Error::Unavailable(io_error.to_string()),
        Error::Invalid(message) => Error::Invalid(message.clone()),
        Error::Corrupt(message) => Error::Corrupt(message.clone()),
        Error::Missing(message) => Error::Missing(message.clone()),
        Error::Conflict(message) => Error::Conflict(message.clone()),
        Error::Busy(message) => Error::Busy(message.clone()),
        Error::Limit(message) => Error::Limit(message.clone()),
        Error::Unavailable(message) => Error::Unavailable(message.clone()),
    }
}

/// One staged record, decoded from the staging file.
struct Staged {
    reader: BufReader<File>,
    remaining: usize,
}

impl Staged {
    fn next_record(&mut self) -> Result<Option<(Vec<u8>, Option<Vec<u8>>)>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut header = [0u8; STAGE_HEADER];
        match self.reader.read_exact(&mut header) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(Error::corrupt("staged bulk load is truncated"));
            }
            Err(error) => return Err(error.into()),
        }
        let kind = header[0];
        let key_len = u32::from_le_bytes(header[1..5].try_into().unwrap()) as usize;
        if key_len == 0 || key_len > MAX_KEY_BYTES {
            return Err(Error::corrupt("staged bulk load key length"));
        }
        let mut key = vec![0u8; key_len];
        self.reader.read_exact(&mut key)?;
        let value = match kind {
            KIND_DELETE => None,
            KIND_PUT => {
                let mut size = [0u8; 4];
                self.reader.read_exact(&mut size)?;
                let value_len = u32::from_le_bytes(size) as usize;
                if value_len > MAX_VALUE_BYTES {
                    return Err(Error::corrupt("staged bulk load value length"));
                }
                let mut value = vec![0u8; value_len];
                self.reader.read_exact(&mut value)?;
                Some(value)
            }
            _ => return Err(Error::corrupt("staged bulk load record kind")),
        };
        self.remaining -= 1;
        Ok(Some((key, value)))
    }
}

impl Engine {
    /// Open a bulk load. Ordinary writes keep committing while records are
    /// staged; a write that succeeds on a staged key after this point makes
    /// the whole load fail with a conflict at commit time.
    pub fn begin_ingest(&self) -> Result<IngestOpen> {
        self.health.ensure()?;
        let sequence = self.views.read()?.index.sequence();
        let open = self.ingests()?.begin(sequence)?;
        // Invalidate the heartbeat before replying, as for ordinary writes.
        self.health.write(|| Ok(()))?;
        Ok(open)
    }

    /// Stage ascending, unique records for an open bulk load.
    pub fn ingest_add(&self, token: u64, mutations: Vec<Mutation>) -> Result<IngestProgress> {
        self.health.ensure()?;
        let progress = self.ingests()?.add(token, &mutations)?;
        self.health.write(|| Ok(()))?;
        Ok(progress)
    }

    /// Discard an open bulk load and its staged values.
    pub fn ingest_abort(&self, token: u64) -> Result<()> {
        self.ingests()?.abort(token)
    }

    /// Commit an open bulk load as one journal transaction at one sequence.
    pub fn ingest_commit(&self, token: u64) -> Result<IngestReport> {
        let session = self.ingests()?.take(token)?;
        let outcome = self.commit_staged(token, &session);
        session.remove();
        outcome
    }

    /// Commit a complete ascending batch in one atomic, durable operation.
    pub fn ingest(&self, mutations: Vec<Mutation>) -> Result<IngestReport> {
        self.health.ensure()?;
        check_bulk(&mutations)?;
        let count = mutations.len();
        let start = self.views.read()?.index.sequence();
        let mut writer = self.writer()?;
        self.health.ensure()?;
        self.check_conflicts(mutations.iter().map(|mutation| mutation.key()), start)?;
        let sequence = next_sequence(&self.views.read()?.index)?;
        self.health.write(|| {
            let changes = mutations.into_iter().map(|mutation| Ok(match mutation {
                Mutation::Put { key, value } => (key, Some(value)),
                Mutation::Delete { key } => (key, None),
            }));
            self.write_bulk(&mut writer, sequence, changes)
        })?;
        Ok(IngestReport { token: 0, sequence, count })
    }

    fn commit_staged(&self, token: u64, session: &Session) -> Result<IngestReport> {
        if let Some(failure) = &session.failure {
            return Err(repeat(failure));
        }
        if session.count == 0 {
            return Err(Error::invalid("bulk load contains no records"));
        }
        let start = session.start_sequence;
        let count = session.count;
        // Resolve conflicts before touching value files or the journal: a
        // rejected load leaves no trace.
        let mut keys = Vec::with_capacity(count);
        let mut staged = Staged { reader: session.reader()?, remaining: count };
        while let Some((key, _value)) = staged.next_record()? {
            keys.push(key);
        }
        if staged.remaining != 0 {
            return Err(Error::corrupt("staged bulk load record count mismatch"));
        }
        let mut writer = self.writer()?;
        self.health.ensure()?;
        self.check_conflicts(keys.iter().map(|key| &key[..]), start)?;
        let sequence = next_sequence(&self.views.read()?.index)?;
        self.health.write(|| {
            let mut staged = Staged { reader: session.reader()?, remaining: count };
            let changes = std::iter::from_fn(|| staged.next_record().transpose());
            self.write_bulk(&mut writer, sequence, changes)?;
            if staged.remaining != 0 {
                return Err(Error::corrupt("staged bulk load record count mismatch"));
            }
            Ok(())
        })?;
        Ok(IngestReport { token, sequence, count })
    }

    fn check_conflicts<'a>(
        &self,
        keys: impl Iterator<Item = &'a [u8]>,
        start: u64,
    ) -> Result<()> {
        let state = self.views.read()?;
        let current = state.index.sequence();
        for key in keys {
            if let Some(Version { sequence, .. }) = state.index.visible(key, current) {
                if sequence > start {
                    return Err(Error::Conflict(
                        "an ordinary write updated a bulk load key after the load began".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Append every value, sync them, then journal the whole batch as one
    /// transaction. A crash before the journal frame leaves the batch
    /// invisible; after it, the batch is complete on replay.
    fn write_bulk(
        &self,
        writer: &mut Writer,
        sequence: u64,
        records: impl Iterator<Item = Result<(Vec<u8>, Option<Vec<u8>>)>>,
    ) -> Result<()> {
        let mut changes = Vec::new();
        for record in records {
            let (key, value) = record?;
            let new = match value {
                Some(value) => Some(writer.segments.append(&key, sequence, &value)?),
                None => None,
            };
            changes.push(CommitChange { key, new });
        }
        writer.segments.sync_data()?;
        self.control.arrive(Boundary::ValuesSynced);
        let operation = writer.record(Operation::BulkCommit { sequence, changes })?;
        self.control.arrive(Boundary::WalSynced);
        self.views.write()?.index.apply(operation)?;
        Ok(())
    }

    pub(super) fn ingests(&self) -> Result<std::sync::MutexGuard<'_, Sessions>> {
        self.ingests.lock().map_err(|_| Error::Unavailable("bulk load lock failed".into()))
    }
}

fn next_sequence(index: &crate::index::Index) -> Result<u64> {
    index
        .sequence()
        .checked_add(1)
        .ok_or_else(|| Error::limit("commit sequence exhausted"))
}

fn check_bulk(mutations: &[Mutation]) -> Result<()> {
    if mutations.is_empty() || mutations.len() > MAX_INGEST_MUTATIONS {
        return Err(Error::invalid("bulk load needs 1..262144 records"));
    }
    let mut previous: Option<Vec<u8>> = None;
    let mut bytes = 0;
    for mutation in mutations {
        let key = mutation.key();
        validate_key(key)?;
        if previous.as_ref().is_some_and(|last| last.as_slice() >= key) {
            return Err(Error::invalid("bulk load keys must be strictly ascending and unique"));
        }
        if let Mutation::Put { value, .. } = mutation {
            validate_value(value)?;
        }
        bytes += mutation.input_bytes();
        if bytes > MAX_INGEST_BYTES {
            return Err(Error::limit("bulk load exceeds 256 MiB"));
        }
        previous = Some(key.to_vec());
    }
    Ok(())
}
