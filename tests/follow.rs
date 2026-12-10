#![cfg(unix)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use walweave::recovery::{Engine, Options};
use walweave::{Error, Mutation};

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        static ID: AtomicU64 = AtomicU64::new(0);
        let id = ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("walweave-follow-test-{}-{id}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn store(&self) -> PathBuf {
        self.0.join("store")
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(path: &std::path::Path) -> Engine {
    Engine::open(
        path,
        Options { segment_target: 4096, ..Options::default() },
    )
    .unwrap()
}

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put { key: key.to_vec(), value: value.to_vec() }
}

fn delete(key: &[u8]) -> Mutation {
    Mutation::Delete { key: key.to_vec() }
}

fn assert_gap(error: Error) {
    assert_eq!(error.code(), "gap", "expected a gap error, got {error}");
    assert!(matches!(error, Error::Gap(_)));
}

#[test]
fn follow_reads_every_batch_in_commit_order_with_writes_and_deletes() {
    let temp = Temp::new();
    let engine = open(&temp.store());

    engine
        .commit(vec![put(b"a", b"\x01\x02old"), put(b"b", b"bb")])
        .unwrap();
    engine
        .commit(vec![delete(b"a"), put(b"c", b"")])
        .unwrap();
    engine
        .commit(vec![put(b"a", b"new"), delete(b"b")])
        .unwrap();

    let lease = engine.follow_open(0, None).unwrap();
    assert_eq!(lease.cursor, 0);
    assert_eq!(lease.head, 3);

    let page = engine.follow_next(lease.token, 1).unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(
        page.events[0].mutations,
        vec![put(b"a", b"\x01\x02old"), put(b"b", b"bb")]
    );

    // The consumer has not acknowledged: the next fetch redelivers commit 1
    // (at-least-once resume after a dropped connection).
    let redelivery = engine.follow_next(lease.token, 1).unwrap();
    assert_eq!(redelivery.events[0].sequence, 1);
    assert_eq!(
        redelivery.events[0].mutations,
        vec![put(b"a", b"\x01\x02old"), put(b"b", b"bb")]
    );

    engine.follow_ack(lease.token, Some(1)).unwrap();
    let second = engine.follow_next(lease.token, 1).unwrap();
    assert_eq!(second.events[0].sequence, 2);
    assert_eq!(
        second.events[0].mutations,
        vec![delete(b"a"), put(b"c", b"")]
    );

    engine.follow_ack(lease.token, Some(2)).unwrap();
    let third = engine.follow_next(lease.token, 1).unwrap();
    assert_eq!(third.events[0].sequence, 3);
    assert_eq!(
        third.events[0].mutations,
        vec![put(b"a", b"new"), delete(b"b")]
    );

    engine.follow_ack(lease.token, Some(3)).unwrap();
    let caught_up = engine.follow_next(lease.token, 1).unwrap();
    assert!(caught_up.events.is_empty());
    assert_eq!(caught_up.head, 3);

    // Stateless cursor form addresses exactly the next commit.
    assert_eq!(engine.follow_after(0).unwrap().unwrap().sequence, 1);
    assert_eq!(engine.follow_after(1).unwrap().unwrap().sequence, 2);
    assert!(engine.follow_after(3).unwrap().is_none());

    engine.follow_close(lease.token).unwrap();
    assert!(matches!(
        engine.follow_ack(lease.token, None),
        Err(Error::Missing(_))
    ));
}

#[test]
fn named_follow_lease_resumes_the_same_server_side_cursor() {
    let temp = Temp::new();
    let engine = open(&temp.store());
    engine.commit(vec![put(b"k", b"v1")]).unwrap();

    let first = engine.follow_open(0, Some("warehouse-sync".into())).unwrap();
    let second = engine.follow_open(0, Some("warehouse-sync".into())).unwrap();
    assert_eq!(first.token, second.token);
    assert_eq!(first.name.as_deref(), Some("warehouse-sync"));

    let entries = engine.follow_list().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].token, first.token);
    assert_eq!(engine.follow_status().unwrap(), (1, 1));

    engine.follow_close(first.token).unwrap();
    assert_eq!(engine.follow_list().unwrap().len(), 0);
    // The name is released and can be reused.
    let reopened = engine.follow_open(0, Some("warehouse-sync".into())).unwrap();
    assert_ne!(reopened.token, first.token);
    engine.follow_close(reopened.token).unwrap();
}

#[test]
fn unacknowledged_commit_bytes_survive_overwrite_compaction_and_cleaning() {
    let temp = Temp::new();
    let store = temp.store();
    let engine = open(&store);

    let old_a = vec![0xa5u8; 3000];
    let old_b = b"old-bytes".to_vec();
    // Commit 1 is the batch the follower has read but not acknowledged.
    engine
        .commit(vec![put(b"a", &old_a), put(b"b", &old_b)])
        .unwrap();

    let lease = engine.follow_open(0, Some("lagging-consumer".into())).unwrap();
    let delivered = engine.follow_next(lease.token, 1).unwrap();
    assert_eq!(delivered.events[0].sequence, 1);

    // Simulate a disconnect: no ACK. The source keeps overwriting the same
    // keys and advances through several batches (including a deletion and a
    // new key in the same commits).
    for sequence in 2..=6u64 {
        let mut mutations = vec![put(b"a", &vec![sequence as u8; 3000])];
        if sequence == 3 {
            mutations.push(delete(b"b"));
        }
        if sequence == 4 {
            mutations.push(put(b"c", b"side-value"));
        }
        engine.commit(mutations).unwrap();
    }

    engine.flush().unwrap();
    engine.compact().unwrap();
    for _ in 0..8 {
        let report = engine.clean(256).unwrap();
        if report.segments_removed == 0 && report.records_relocated == 0 {
            break;
        }
    }
    engine.compact().unwrap();

    // The follow cursor pins every version after 0; PLAN must report pinned
    // bytes for the segments holding commit 1's historical frames.
    let plan = engine.plan_reclaim().unwrap();
    assert!(
        plan.segments.iter().any(|segment| segment.pinned_bytes > 0),
        "follow lease should pin historical commit bytes: {plan:?}"
    );
    assert!(store.join("values/00000000000000000001.vlog").exists());

    // Reconnect (new socket connection in deployment) with the same token:
    // commit 1 is replayed in order with the exact original batch bytes, even
    // though the live value of `a` is now commit 6's payload.
    let replayed = engine.follow_next(lease.token, 1).unwrap();
    let event = &replayed.events[0];
    assert_eq!(event.sequence, 1);
    assert_eq!(event.mutations.len(), 2);
    assert_eq!(event.mutations[0], put(b"a", &old_a));
    assert_eq!(event.mutations[1], put(b"b", &old_b));
    assert_eq!(
        engine.get(walweave::snapshot::ReadRequest::Latest, b"a").unwrap(),
        walweave::snapshot::ValueStatus::Present { version: 6, bytes: vec![6u8; 3000] }
    );

    // After acknowledgement and lease close, the pin is released and cleaning
    // reclaims the old frames. A cursor at 0 must then report a gap rather
    // than silently returning the newest commit.
    engine.follow_ack(lease.token, Some(1)).unwrap();
    engine.follow_close(lease.token).unwrap();
    engine.compact().unwrap();
    for _ in 0..10 {
        engine.clean(256).unwrap();
    }
    assert!(!store.join("values/00000000000000000001.vlog").exists());

    let gap = engine.follow_after(0).unwrap_err();
    assert_gap(gap);

    let late_lease = engine.follow_open(0, None).unwrap();
    let token_gap = engine.follow_next(late_lease.token, 1).unwrap_err();
    assert_gap(token_gap);
    engine.follow_close(late_lease.token).unwrap();
}

#[test]
fn cursor_beyond_retention_reports_gap_and_never_jumps_to_head() {
    let temp = Temp::new();
    let store = temp.store();
    let engine = open(&store);

    engine.commit(vec![put(b"k", &vec![7u8; 3000])]).unwrap();
    for sequence in 2..=8u64 {
        engine.commit(vec![put(b"k", &vec![sequence as u8; 3000])]).unwrap();
    }
    engine.compact().unwrap();
    for _ in 0..10 {
        engine.clean(256).unwrap();
    }

    // Only the active segment with the latest version survives; all older
    // segments (and their original bytes) were reclaimed.
    assert!(!store.join("values/00000000000000000001.vlog").exists());
    assert!(!store.join("values/00000000000000000002.vlog").exists());

    let gap = engine.follow_after(0).unwrap_err();
    assert_gap(gap);
    let gap = engine.follow_after(1).unwrap_err();
    assert_gap(gap);

    // A cursor at the head is an empty result, not a jump back and not an error.
    assert!(engine.follow_after(8).unwrap().is_none());
    // The live latest is still exactly commit 8's bytes.
    assert_eq!(
        engine.get(walweave::snapshot::ReadRequest::Latest, b"k").unwrap(),
        walweave::snapshot::ValueStatus::Present { version: 8, bytes: vec![8u8; 3000] }
    );
}

#[test]
fn follow_replay_works_after_engine_reopen() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        engine
            .commit(vec![put(b"a", b"persist-me"), delete(b"b")])
            .unwrap();
        engine.commit(vec![put(b"b", b"back")]).unwrap();
    }

    let engine = open(&store);
    let first = engine.follow_after(0).unwrap().unwrap();
    assert_eq!(first.sequence, 1);
    assert_eq!(
        first.mutations,
        vec![put(b"a", b"persist-me"), delete(b"b")]
    );
    let second = engine.follow_after(1).unwrap().unwrap();
    assert_eq!(second.sequence, 2);
    assert_eq!(second.mutations, vec![put(b"b", b"back")]);
}

#[test]
fn follow_page_returns_several_commits_in_order() {
    let temp = Temp::new();
    let engine = open(&temp.store());
    for sequence in 1..=5u64 {
        engine
            .commit(vec![put(b"k", &vec![sequence as u8; 16])])
            .unwrap();
    }
    let lease = engine.follow_open(0, None).unwrap();
    let page = engine.follow_next(lease.token, 3).unwrap();
    assert_eq!(page.events.len(), 3);
    assert_eq!(page.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![1, 2, 3]);
    assert_eq!(page.events[2].mutations, vec![put(b"k", &vec![3u8; 16])]);

    // The fetch did not advance the acknowledged cursor: the same page is
    // served again until ACK.
    let again = engine.follow_next(lease.token, 3).unwrap();
    assert_eq!(again.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![1, 2, 3]);

    engine.follow_ack(lease.token, Some(3)).unwrap();
    let rest = engine.follow_next(lease.token, 10).unwrap();
    assert_eq!(rest.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), vec![4, 5]);
    engine.follow_close(lease.token).unwrap();
}

#[test]
fn follow_rejects_bad_limits_and_unknown_tokens() {
    let temp = Temp::new();
    let engine = open(&temp.store());
    engine.commit(vec![put(b"a", b"v")]).unwrap();

    let lease = engine.follow_open(0, None).unwrap();
    assert!(matches!(
        engine.follow_next(lease.token, 0),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        engine.follow_next(lease.token, 10_000),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        engine.follow_next(lease.token + 999, 1),
        Err(Error::Missing(_))
    ));
    assert!(matches!(
        engine.follow_open(100, None),
        Err(Error::Invalid(_))
    ));
    assert!(engine.follow_close(lease.token).is_ok());
    assert!(matches!(
        engine.follow_ack(lease.token, None),
        Err(Error::Missing(_))
    ));
}
