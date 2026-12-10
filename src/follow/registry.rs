//! Server-side follow cursors for ordered commit replay.
//!
//! A follow lease is the replication counterpart of a snapshot lease: it is
//! identified by a token that is usable across connections for the life of the
//! running server. The lease records the consumer's acknowledged commit
//! sequence (`cursor`). Every commit after that cursor is pinned by the
//! retention machinery, so its original value bytes stay readable even when
//! later commits overwrite the same keys and cleaning reclaims whole value
//! segments. Advancing the cursor with an acknowledgement releases the pin.
//!
//! A cursor that can no longer be reconstructed (its commit or its value bytes
//! were reclaimed before the consumer caught up) produces
//! [`crate::Error::Gap`]; the stream never silently jumps to the newest commit.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use crate::{Error, Result};

pub const MAX_FOLLOW_LEASES: usize = 4096;
pub const MAX_FOLLOW_NAME_LEN: usize = 64;

/// Public snapshot of a follow lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FollowLeaseInfo {
    pub token: u64,
    pub name: Option<String>,
    /// Last commit sequence the consumer acknowledged (the resume cursor).
    pub cursor: u64,
    /// Highest commit sequence handed out by `next` so far.
    pub delivered: u64,
    /// Current store head sequence at the time the info was built.
    pub head: u64,
    pub age_millis: u128,
}

#[derive(Debug)]
pub(super) struct FollowLease {
    pub(super) token: u64,
    pub(super) name: Option<String>,
    pub(super) cursor: u64,
    pub(super) delivered: u64,
    started: Instant,
}

impl FollowLease {
    fn info(&self, head: u64, now: Instant) -> FollowLeaseInfo {
        FollowLeaseInfo {
            token: self.token,
            name: self.name.clone(),
            cursor: self.cursor,
            delivered: self.delivered,
            head,
            age_millis: now.duration_since(self.started).as_millis(),
        }
    }
}

/// In-memory registry of follow leases, mirroring the snapshot token registry.
#[derive(Debug, Default)]
pub(crate) struct FollowRegistry {
    next_token: u64,
    leases: BTreeMap<u64, FollowLease>,
    names: BTreeMap<String, u64>,
}

impl FollowRegistry {
    /// Open a new lease positioned at `after` (the last acknowledged sequence).
    ///
    /// A non-empty `name` is a stable consumer identity: opening the same name
    /// again resumes the existing lease instead of creating a second one.
    pub(crate) fn open(
        &mut self,
        after: u64,
        name: Option<String>,
        head: u64,
        now: Instant,
    ) -> Result<FollowLeaseInfo> {
        if after > head {
            return Err(Error::invalid(format!(
                "follow cursor {after} is ahead of current sequence {head}"
            )));
        }
        if let Some(name) = &name {
            validate_name(name)?;
            if let Some(&token) = self.names.get(name) {
                let lease = self
                    .leases
                    .get_mut(&token)
                    .expect("name index points at a lease");
                return Ok(lease.info(head, now));
            }
        }
        if self.leases.len() >= MAX_FOLLOW_LEASES {
            return Err(Error::limit("follow lease limit reached; close idle followers"));
        }
        let token = self
            .next_token
            .checked_add(1)
            .ok_or_else(|| Error::limit("follow token exhausted"))?;
        self.next_token = token;
        if let Some(name) = &name {
            self.names.insert(name.clone(), token);
        }
        let lease = FollowLease {
            token,
            name,
            cursor: after,
            delivered: after,
            started: now,
        };
        let info = lease.info(head, now);
        self.leases.insert(token, lease);
        Ok(info)
    }

    fn resolve(&self, token: u64) -> Result<&FollowLease> {
        self.leases
            .get(&token)
            .ok_or_else(|| Error::Missing(format!("follow token {token} is not open")))
    }

    fn resolve_mut(&mut self, token: u64) -> Result<&mut FollowLease> {
        self.leases
            .get_mut(&token)
            .ok_or_else(|| Error::Missing(format!("follow token {token} is not open")))
    }

    pub(crate) fn info(&self, token: u64, head: u64, now: Instant) -> Result<FollowLeaseInfo> {
        Ok(self.resolve(token)?.info(head, now))
    }

    /// Checkpoint the implicit cursor used by the stateless `FOLLOW <cursor>`
    /// form. The cursor argument is the consumer's last acknowledged sequence;
    /// the registry keeps the high-water mark so a retried older cursor can
    /// never shrink the retention pin. Returns the lease token.
    pub(crate) fn checkpoint_default(
        &mut self,
        after: u64,
        head: u64,
        now: Instant,
    ) -> Result<u64> {
        if after > head {
            return Err(Error::invalid(format!(
                "follow cursor {after} is ahead of current sequence {head}"
            )));
        }
        const DEFAULT_NAME: &str = "default";
        if let Some(&token) = self.names.get(DEFAULT_NAME) {
            let lease = self.resolve_mut(token)?;
            if after > lease.cursor {
                lease.cursor = after;
            }
            Ok(token)
        } else {
            let info = self.open(after, Some(DEFAULT_NAME.to_owned()), head, now)?;
            Ok(info.token)
        }
    }

    pub(crate) fn mark_delivered(&mut self, token: u64, sequence: u64) -> Result<()> {
        let lease = self.resolve_mut(token)?;
        if sequence > lease.delivered {
            lease.delivered = sequence;
        }
        Ok(())
    }

    /// Advance the acknowledged cursor. `sequence` is the last commit the
    /// consumer durably processed; when `None`, the last delivered commit is
    /// acknowledged.
    pub(crate) fn ack(
        &mut self,
        token: u64,
        sequence: Option<u64>,
        head: u64,
        now: Instant,
    ) -> Result<FollowLeaseInfo> {
        let lease = self.resolve_mut(token)?;
        let target = match sequence {
            Some(sequence) => sequence,
            None => lease.delivered,
        };
        if target < lease.cursor {
            return Err(Error::invalid(format!(
                "follow acknowledgement {target} precedes cursor {}",
                lease.cursor
            )));
        }
        if target > head {
            return Err(Error::invalid(format!(
                "follow acknowledgement {target} is ahead of current sequence {head}"
            )));
        }
        lease.cursor = target;
        if lease.delivered < target {
            lease.delivered = target;
        }
        Ok(lease.info(head, now))
    }

    pub(crate) fn close(&mut self, token: u64) -> Result<()> {
        let lease = self
            .leases
            .remove(&token)
            .ok_or_else(|| Error::Missing(format!("follow token {token} is not open")))?;
        if let Some(name) = lease.name {
            self.names.remove(&name);
        }
        Ok(())
    }

    pub(crate) fn list(&self, head: u64, now: Instant) -> Vec<FollowLeaseInfo> {
        self.leases
            .values()
            .map(|lease| lease.info(head, now))
            .collect()
    }

    /// Acknowledged cursors whose pending commit versions must be retained by
    /// compaction and reclaim.
    pub(crate) fn cursors(&self) -> BTreeSet<u64> {
        self.leases.values().map(|lease| lease.cursor).collect()
    }

    pub(crate) fn len(&self) -> usize {
        self.leases.len()
    }
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_FOLLOW_NAME_LEN {
        return Err(Error::invalid(format!(
            "follow name must be 1..{MAX_FOLLOW_NAME_LEN} bytes"
        )));
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(Error::invalid(
            "follow name may only contain ASCII letters, digits, '.', '_' and '-'",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_lease_resumes_and_acks_monotonically() {
        let now = Instant::now();
        let mut registry = FollowRegistry::default();
        let first = registry.open(0, Some("sync-a".into()), 10, now).unwrap();
        assert_eq!(first.token, 1);
        let resumed = registry.open(0, Some("sync-a".into()), 10, now).unwrap();
        assert_eq!(resumed.token, first.token);
        registry.mark_delivered(first.token, 3).unwrap();
        let info = registry.ack(first.token, Some(2), 10, now).unwrap();
        assert_eq!(info.cursor, 2);
        assert_eq!(registry.info(first.token, 10, now).unwrap().cursor + 1, 3);
        assert!(registry.ack(first.token, Some(1), 10, now).is_err());
        registry.close(first.token).unwrap();
        assert!(registry.resolve(first.token).is_err());
        // The name is released with the lease.
        let reopened = registry.open(0, Some("sync-a".into()), 10, now).unwrap();
        assert_eq!(reopened.token, 2);
    }

    #[test]
    fn open_rejects_cursor_beyond_head() {
        let mut registry = FollowRegistry::default();
        assert!(matches!(
            registry.open(11, None, 10, Instant::now()),
            Err(Error::Invalid(_))
        ));
    }
}
