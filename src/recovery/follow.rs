//! Engine implementation of ordered follow replay with acknowledgement pins.
//!
//! The commit order comes from the journal's complete commit frames. Each
//! frame lists the exact keys and the original value references of the batch;
//! the bytes are resolved through the current index version (which follow
//! retention keeps mapped to the live owner, including relocations performed
//! by cleaning) and verified against the value frame.

use crate::follow::{FollowEvent, FollowLeaseInfo, FollowPage};
use crate::value::Segments;
use crate::wal::Operation;
use crate::{Error, Mutation, Result};

use super::engine::Engine;

/// Maximum number of commits in one token fetch that requests more than one.
pub const MAX_FOLLOW_PAGE_COMMITS: usize = 64;
/// Decoded value-byte budget for a multi-commit page (single commits are
/// always served whole, bounded by the global batch/value limits).
pub const MAX_FOLLOW_PAGE_BYTES: usize = 16 * 1024 * 1024;

fn hex_bytes(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 15) as usize] as char);
    }
    out
}

impl Engine {
    /// Open (or resume, for a stable name) a follow lease at `after`, the
    /// sequence of the last acknowledged commit. `after` must not exceed the
    /// current head.
    pub fn follow_open(&self, after: u64, name: Option<String>) -> Result<FollowLeaseInfo> {
        self.health.ensure()?;
        self.views.follow_open(after, name)
    }

    /// Acknowledge that the consumer durably processed through `sequence`
    /// (or the last delivered commit when `sequence` is `None`). This releases
    /// the retention pin for commits at or below the new cursor.
    pub fn follow_ack(
        &self,
        token: u64,
        sequence: Option<u64>,
    ) -> Result<FollowLeaseInfo> {
        self.health.ensure()?;
        self.views.follow_ack(token, sequence)
    }

    /// Close a follow lease and release its retention pin.
    pub fn follow_close(&self, token: u64) -> Result<()> {
        self.views.follow_close(token)
    }

    /// List live follow leases.
    pub fn follow_list(&self) -> Result<Vec<FollowLeaseInfo>> {
        self.health.ensure()?;
        self.views.follow_list()
    }

    /// Current commit head and number of live follow leases.
    pub fn follow_status(&self) -> Result<(u64, usize)> {
        self.health.ensure()?;
        let head = self.views.read()?.index.sequence();
        Ok((head, self.views.follow_count()))
    }

    /// Fetch the next page of commits after the lease's acknowledged cursor.
    ///
    /// The lease cursor is not advanced by a fetch; the consumer must call
    /// [`Engine::follow_ack`] after durably processing the events. A fetch may
    /// therefore redeliver the same commit after a reconnect, which gives
    /// at-least-once delivery. An empty page means the cursor is at the head.
    pub fn follow_next(&self, token: u64, limit: usize) -> Result<FollowPage> {
        self.health.ensure()?;
        if limit == 0 || limit > MAX_FOLLOW_PAGE_COMMITS {
            return Err(Error::invalid(format!(
                "follow limit must be 1..{MAX_FOLLOW_PAGE_COMMITS}"
            )));
        }
        let info = self.views.follow_info(token)?;
        let cursor = info.cursor;
        let head = info.head;
        let start = cursor
            .checked_add(1)
            .ok_or_else(|| Error::limit("follow cursor sequence exhausted"))?;
        if start > head {
            return Ok(FollowPage { token, cursor, head, events: Vec::new() });
        }

        let mut events = Vec::new();
        let mut page_bytes = 0usize;
        for sequence in start..=head {
            if events.len() >= limit {
                break;
            }
            let event = self.load_follow_commit(sequence)?;
            let event_bytes = event
                .mutations
                .iter()
                .map(|mutation| match mutation {
                    Mutation::Put { value, .. } => value.len(),
                    Mutation::Delete { .. } => 0,
                })
                .sum::<usize>();
            if !events.is_empty() && page_bytes + event_bytes > MAX_FOLLOW_PAGE_BYTES {
                break;
            }
            page_bytes += event_bytes;
            // Delivery is recorded only after every byte of the commit was
            // resolved and verified. The acknowledged cursor stays put.
            self.views.follow_mark_delivered(token, sequence)?;
            events.push(event);
            if events.len() >= limit {
                break;
            }
        }
        Ok(FollowPage { token, cursor, head, events })
    }

    /// Cursor-based fetch used by the `FOLLOW <after>` protocol form.
    ///
    /// The cursor is the consumer's durable acknowledgement position, so the
    /// call checkpoints the implicit default follow lease: later compaction
    /// and cleaning retain every commit after that cursor until a higher
    /// cursor is presented. The event itself is then resolved exactly as in
    /// [`Engine::follow_after`]; a missing reclaimed owner is a [`Error::Gap`].
    pub fn follow_cursor(&self, after: u64) -> Result<Option<FollowEvent>> {
        self.health.ensure()?;
        self.views.follow_checkpoint_cursor(after)?;
        self.follow_after(after)
    }

    /// Stateless cursor fetch: return the single commit immediately after
    /// `after`, or `Ok(None)` when the cursor is already at the head.
    ///
    /// Unlike a token lease this does not install a retention pin; callers
    /// that must survive a disconnect across later reclamation should use
    /// [`Engine::follow_open`] / [`Engine::follow_next`] /
    /// [`Engine::follow_ack`], or the checkpointing [`Engine::follow_cursor`].
    /// A cursor whose commit bytes were reclaimed returns [`Error::Gap`].
    pub fn follow_after(&self, after: u64) -> Result<Option<FollowEvent>> {
        self.health.ensure()?;
        let head = self.views.read()?.index.sequence();
        let Some(sequence) = after.checked_add(1) else {
            return Err(Error::limit("follow cursor sequence exhausted"));
        };
        if sequence > head {
            return Ok(None);
        }
        Ok(Some(self.load_follow_commit(sequence)?))
    }

    /// Reconstruct one committed event in commit order.
    ///
    /// The journal frame is the authoritative batch definition. Put payloads
    /// are read through the exact version slot of the live index (which a
    /// follow pin keeps current across compaction and relocation); if the
    /// version was already pruned, the original journal reference is tried
    /// while its segment still exists. Missing reclaimed owners are reported as
    /// a retention gap rather than masked by serving a newer commit.
    fn load_follow_commit(&self, sequence: u64) -> Result<FollowEvent> {
        let entry = {
            let mut writer = self.writer()?;
            writer.journal.find_commit(sequence)?
        };
        let Some(entry) = entry else {
            return Err(Error::gap(format!(
                "commit {sequence} is not available in the retained journal; \
                 cursor is outside the follow retention range"
            )));
        };
        let Operation::Commit { sequence: found, changes } = entry.operation else {
            return Err(Error::corrupt(format!(
                "follow lookup at sequence {sequence} returned a relocation transaction"
            )));
        };
        debug_assert_eq!(found, sequence);

        // The file guard spans every physical read so cleaning cannot remove a
        // segment while this commit's bytes are being resolved.
        let _files = self.views.protect()?;
        let state = self.views.read()?;
        let mut mutations = Vec::with_capacity(changes.len());
        for change in changes {
            match change.new {
                None => mutations.push(Mutation::Delete { key: change.key }),
                Some(original) => {
                    let indexed = state.index.version(&change.key, found);
                    let current = indexed.and_then(|version| version.reference).unwrap_or(original);
                    let bytes = match Segments::read_follow_at(
                        &self.segments_directory,
                        current,
                        &change.key,
                        found,
                    )? {
                        Some(bytes) => bytes,
                        None if current != original => {
                            match Segments::read_follow_at(
                                &self.segments_directory,
                                original,
                                &change.key,
                                found,
                            )? {
                                Some(bytes) => bytes,
                                None => {
                                    return Err(gap_reclaimed(found, &change.key, current));
                                }
                            }
                        }
                        None => return Err(gap_reclaimed(found, &change.key, current)),
                    };
                    mutations.push(Mutation::Put { key: change.key, value: bytes });
                }
            }
        }
        Ok(FollowEvent::new(found, mutations))
    }
}

fn gap_reclaimed(sequence: u64, key: &[u8], reference: crate::value::Reference) -> Error {
    Error::gap(format!(
        "commit {sequence} key {} bytes were reclaimed (segment {} offset {}); \
         the follow cursor is beyond the retention range and cannot jump to the latest commit",
        hex_bytes(key),
        reference.segment,
        reference.offset,
    ))
}
