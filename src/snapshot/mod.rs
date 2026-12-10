mod points;
mod reader;
mod registry;

pub use reader::{MultiRead, ReadEntry, ReadRequest, ScanRequest, ValueStatus, MAX_SCAN_BYTES, MAX_SCAN_ITEMS};
pub use registry::Snapshot;

pub(crate) use points::{check_sequences, Points};
pub(crate) use reader::ViewIndex;
pub(crate) use registry::MAX_SNAPSHOTS;

use crate::{Error, Result};

/// Durable read point names are 1-128 bytes on the wire.
pub const MAX_NAME_BYTES: usize = 128;

pub fn validate_name(name: &[u8]) -> Result<()> {
    if name.is_empty() || name.len() > MAX_NAME_BYTES {
        return Err(Error::invalid(format!(
            "read point name must be between 1 and {MAX_NAME_BYTES} bytes"
        )));
    }
    Ok(())
}
