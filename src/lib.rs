//! A single-writer directory store with an MVCC index and an external value log.

mod codec;
pub mod index;
pub mod reclaim;
pub mod recovery;
pub mod snapshot;
pub mod value;
pub mod wal;

use std::fmt;
use std::io;

pub const MAX_KEY_BYTES: usize = 512;
pub const MAX_VALUE_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_MUTATIONS: usize = 1024;
/// A bulk load may hold far more records than an interactive batch.
pub const MAX_INGEST_MUTATIONS: usize = 262_144;
/// Values staged for one bulk load are held until the load commits.
pub const MAX_INGEST_BYTES: usize = 256 * 1024 * 1024;
/// Concurrent bulk loads share the writer and their staged values in memory.
pub const MAX_INGEST_LOADERS: usize = 16;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Invalid(String),
    Corrupt(String),
    Missing(String),
    Conflict(String),
    Busy(String),
    Limit(String),
    Unavailable(String),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::Invalid(_) => "invalid",
            Self::Corrupt(_) => "corrupt",
            Self::Missing(_) => "missing",
            Self::Conflict(_) => "conflict",
            Self::Busy(_) => "busy",
            Self::Limit(_) => "limit",
            Self::Unavailable(_) => "unavailable",
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }

    pub fn corrupt(message: impl Into<String>) -> Self {
        Self::Corrupt(message.into())
    }

    pub fn limit(message: impl Into<String>) -> Self {
        Self::Limit(message.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::Invalid(message)
            | Self::Corrupt(message)
            | Self::Missing(message)
            | Self::Conflict(message)
            | Self::Busy(message)
            | Self::Limit(message)
            | Self::Unavailable(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub fn validate_key(key: &[u8]) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err(Error::invalid("key length must be between 1 and 512 bytes"));
    }
    Ok(())
}

pub fn validate_value(value: &[u8]) -> Result<()> {
    if value.len() > MAX_VALUE_BYTES {
        return Err(Error::limit("value exceeds 8 MiB"));
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Mutation {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl Mutation {
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }

    pub fn input_bytes(&self) -> usize {
        let value_len = match self {
            Self::Put { value, .. } => value.len(),
            Self::Delete { .. } => 0,
        };
        self.key().len() + value_len
    }
}
