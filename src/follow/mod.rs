//! Ordered commit replay for a consumer synchronizing another WalWeave store.
//!
//! The follow surface is built from the write-ahead journal's commit frames
//! (the authoritative commit order and the exact batch contents) and the
//! versioned index plus external value segments (the original bytes). Active
//! follow leases extend retention so that commits after a consumer's
//! acknowledged cursor survive overwrite and segment reclamation until the
//! consumer acknowledges them. Requests whose cursor is outside the retained
//! range fail with [`crate::Error::Gap`] instead of skipping ahead.

mod registry;

pub use registry::{FollowLeaseInfo, MAX_FOLLOW_LEASES, MAX_FOLLOW_NAME_LEN};
pub(crate) use registry::FollowRegistry;

use crate::Mutation;

/// One ordered page of follow events returned by a token-based fetch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FollowPage {
    pub token: u64,
    /// The lease's acknowledged cursor before this fetch.
    pub cursor: u64,
    /// Current store head sequence.
    pub head: u64,
    pub events: Vec<FollowEvent>,
}

/// One atomic commit in follow order, with every batch mutation resolved to
/// its original bytes (puts) or a deletion marker.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FollowEvent {
    pub sequence: u64,
    pub mutations: Vec<Mutation>,
}

impl FollowEvent {
    pub(crate) fn new(sequence: u64, mutations: Vec<Mutation>) -> Self {
        Self { sequence, mutations }
    }

    pub fn mutation_count(&self) -> usize {
        self.mutations.len()
    }
}
