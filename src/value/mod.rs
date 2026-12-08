mod format;
mod store;

pub use format::{Reference, SegmentRecord};
pub use store::{ReadFault, SegmentInfo, Segments, SEGMENT_HEADER_BYTES};
pub(crate) use format::ValueIdentity;
