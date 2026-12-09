#![cfg(unix)]

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use walweave::recovery::{audit_store, backup_store, restore_store, AuditOptions, Engine, Options};
use walweave::snapshot::{ReadRequest, ScanRequest, ValueStatus};
use walweave::{Error, Mutation};

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        static ID: AtomicU64 = AtomicU64::new(0);
        let id = ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("walweave-test-{}-{id}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn store(&self) -> PathBuf {
        self.0.join("store")
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn open(path: &Path) -> Engine {
    Engine::open(path, Options { segment_target: 4096, ..Options::default() }).unwrap()
}

fn put(key: &[u8], value: &[u8]) -> Mutation {
    Mutation::Put { key: key.to_vec(), value: value.to_vec() }
}

fn delete(key: &[u8]) -> Mutation {
    Mutation::Delete { key: key.to_vec() }
}

fn present(version: u64, bytes: &[u8]) -> ValueStatus {
    ValueStatus::Present { version, bytes: bytes.to_vec() }
}

#[test]
fn open_point_preserves_batch_version_and_range_through_compaction() {
    let temp = Temp::new();
    let engine = open(&temp.store());
    let old = vec![31; 5000];
    let new = vec![47; 5000];
    assert_eq!(engine.commit(vec![put(b"a", &old), put(b"b", b"side")]).unwrap(), 1);
    let snapshot = engine.open_snapshot().unwrap();
    let view = ReadRequest::Snapshot(snapshot.token);
    assert_eq!(engine.commit(vec![put(b"a", &new), delete(b"b"), put(b"c", b"")]).unwrap(), 2);
    assert_eq!(engine.flush().unwrap().runs, 1);
    assert_eq!(engine.compact().unwrap().sequence, 2);
    let scan = engine.scan(ScanRequest { view, start: Some(b"a".to_vec()), end: Some(b"c".to_vec()), limit: 10 }).unwrap();
    assert_eq!(scan.len(), 2);
    assert_eq!((&scan[0].key[..], &scan[0].bytes[..]), (&b"a"[..], &old[..]));
    assert_eq!(engine.get(ReadRequest::Latest, b"a").unwrap(), present(2, &new));
    assert_eq!(engine.get(ReadRequest::Latest, b"b").unwrap(), ValueStatus::Deleted { version: 2 });
    assert_eq!(engine.get(ReadRequest::Latest, b"c").unwrap(), present(2, b""));
    engine.close_snapshot(snapshot.token).unwrap();
    assert!(matches!(engine.get(view, b"a"), Err(Error::Missing(_))));
}

#[test]
fn flush_and_replay_preserve_checkpoints_and_tombstones() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        engine.commit(vec![put(b"left", b"first")]).unwrap();
        assert_eq!(engine.flush().unwrap().runs, 1);
        engine.commit(vec![put(b"right", b"second")]).unwrap();
        assert_eq!(engine.flush().unwrap().runs, 2);
        engine.commit(vec![delete(b"left")]).unwrap();
    }
    let engine = open(&store);
    assert_eq!(engine.stats().unwrap().journal.recovered_records, 1);
    assert_eq!(engine.get(ReadRequest::Latest, b"left").unwrap(), ValueStatus::Deleted { version: 3 });
    assert_eq!(engine.get(ReadRequest::Latest, b"right").unwrap(), present(2, b"second"));
    assert_eq!(engine.compact().unwrap().runs, 1);
    assert_eq!(engine.verify().unwrap().references, 1);
}

#[test]
fn clean_moves_live_references_and_protects_pinned_segments() {
    let temp = Temp::new();
    let store = temp.store();
    let kept = vec![12; 1100];
    {
        let engine = open(&store);
        engine.commit(vec![put(b"pin", b"first"), put(b"keep", &kept)]).unwrap();
        let read = engine.open_snapshot().unwrap();
        engine.rotate().unwrap();
        engine.commit(vec![put(b"pin", b"second")]).unwrap();
        let first = engine.clean(64 * 1024).unwrap();
        assert_eq!(first.segments_pinned, 1);
        assert_eq!(first.segments_removed, 0);
        assert_eq!(engine.get(ReadRequest::Snapshot(read.token), b"pin").unwrap(), present(1, b"first"));
        engine.close_snapshot(read.token).unwrap();
        let second = engine.clean(64 * 1024).unwrap();
        assert_eq!(second.segments_removed, 1);
        assert_eq!(second.records_relocated, 1);
        assert!(!store.join("values/00000000000000000001.vlog").exists());
    }
    let reopened = open(&store);
    assert_eq!(reopened.get(ReadRequest::Latest, b"pin").unwrap(), present(2, b"second"));
    assert_eq!(reopened.get(ReadRequest::Latest, b"keep").unwrap(), present(1, &kept));
}

fn segment_count(store: &Path) -> usize {
    fs::read_dir(store.join("values")).unwrap().count()
}

#[test]
fn clean_obeys_a_byte_budget_and_drains_segments_over_rounds() {
    let temp = Temp::new();
    let store = temp.store();
    let engine = open(&store);
    // Four records that each fit the budget but together do not.
    let payload = vec![9; 400];
    engine.commit(vec![
        put(b"k1", &payload),
        put(b"k2", &payload),
        put(b"k3", &payload),
        put(b"k4", &payload),
    ]).unwrap();
    engine.rotate().unwrap();
    // A later write lands in a newer segment, leaving the first fully sealed.
    engine.commit(vec![put(b"tail", b"x")]).unwrap();
    let before = segment_count(&store);
    assert!(before >= 2);

    let budget = 512;
    let first = engine.clean(budget).unwrap();
    assert_eq!(first.values_blocked, 0);
    assert!(first.bytes_relocated <= budget);
    assert!(first.records_relocated >= 1);
    // The first segment cannot have been removed: not all of its records moved.
    assert!(store.join("values/00000000000000000001.vlog").exists());
    assert_eq!(first.segments_partial, 1);
    assert_eq!(first.segments_removed, 0);

    let mut total_moved = first.records_relocated;
    let mut rounds = 1;
    loop {
        let report = engine.clean(budget).unwrap();
        total_moved += report.records_relocated;
        rounds += 1;
        if report.segments_removed > 0 {
            assert!(report.segments_removed >= 1);
            break;
        }
        assert!(rounds < 10, "segment never drained within the byte budget");
    }
    assert_eq!(total_moved, 4);
    assert!(!store.join("values/00000000000000000001.vlog").exists());
    for (key, value) in [(b"k1".as_slice(), &payload), (b"k2", &payload), (b"k3", &payload), (b"k4", &payload)] {
        assert_eq!(engine.get(ReadRequest::Latest, key).unwrap(), present(1, value));
    }
    assert_eq!(engine.verify().unwrap().references, 5);
}

#[test]
fn clean_leaves_oversized_values_in_place_and_keeps_moving_the_rest() {
    let temp = Temp::new();
    let store = temp.store();
    let engine = open(&store);
    let oversized = vec![7; 1500];
    engine.commit(vec![
        put(b"big", &oversized),
        put(b"small-a", b"aa"),
        put(b"small-b", b"bb"),
    ]).unwrap();
    engine.rotate().unwrap();
    engine.commit(vec![put(b"tail", b"z")]).unwrap();

    let budget = 512;
    let report = engine.clean(budget).unwrap();
    assert_eq!(report.values_blocked, 1);
    assert!(report.bytes_blocked > budget);
    assert_eq!(report.records_relocated, 2);
    assert!(report.bytes_relocated <= budget);
    assert_eq!(report.segments_partial, 1);
    assert_eq!(report.segments_removed, 0);
    // The blocked record still reads from its original location.
    assert_eq!(engine.get(ReadRequest::Latest, b"big").unwrap(), present(1, &oversized));
    assert_eq!(engine.get(ReadRequest::Latest, b"small-a").unwrap(), present(1, b"aa"));

    // Repeating the same budget cannot make progress on the oversized record.
    let again = engine.clean(budget).unwrap();
    assert_eq!(again.values_blocked, 1);
    assert_eq!(again.records_relocated, 0);
    assert_eq!(again.segments_removed, 0);
    assert!(store.join("values/00000000000000000001.vlog").exists());

    // A budget that covers the record finishes the drain and frees the segment.
    let freed = engine.clean(8 * 1024 * 1024).unwrap();
    assert_eq!(freed.values_blocked, 0);
    assert_eq!(freed.records_relocated, 1);
    assert!(freed.segments_removed >= 1);
    assert!(!store.join("values/00000000000000000001.vlog").exists());
    assert_eq!(engine.get(ReadRequest::Latest, b"big").unwrap(), present(1, &oversized));
    assert_eq!(engine.verify().unwrap().references, 4);
}

#[test]
fn clean_resumes_a_partial_drain_after_reopen() {
    let temp = Temp::new();
    let store = temp.store();
    let payload = vec![5; 400];
    {
        let engine = open(&store);
        engine.commit(vec![
            put(b"k1", &payload),
            put(b"k2", &payload),
            put(b"k3", &payload),
        ]).unwrap();
        engine.rotate().unwrap();
        engine.commit(vec![put(b"tail", b"q")]).unwrap();
        let report = engine.clean(512).unwrap();
        assert_eq!(report.segments_removed, 0);
        assert_eq!(report.segments_partial, 1);
        assert!(report.records_relocated >= 1);
        assert!(store.join("values/00000000000000000001.vlog").exists());
    }

    let reopened = open(&store);
    assert_eq!(reopened.verify().unwrap().references, 4);
    let finished = reopened.clean(8 * 1024 * 1024).unwrap();
    assert!(finished.segments_removed >= 1);
    assert_eq!(finished.values_blocked, 0);
    assert!(!store.join("values/00000000000000000001.vlog").exists());
    for key in [b"k1".as_slice(), b"k2", b"k3"] {
        assert_eq!(reopened.get(ReadRequest::Latest, key).unwrap(), present(1, &payload));
    }
    assert_eq!(reopened.get(ReadRequest::Latest, b"tail").unwrap(), present(2, b"q"));
}

#[test]
fn clean_rejects_out_of_range_byte_budgets() {
    let temp = Temp::new();
    let engine = open(&temp.store());
    engine.commit(vec![put(b"a", b"x")]).unwrap();
    assert!(matches!(engine.clean(0), Err(Error::Invalid(_))));
    assert!(matches!(engine.clean(u64::MAX), Err(Error::Invalid(_))));
}

#[test]
fn torn_tail_is_visible_to_audit_and_recovered_before_append() {
    let temp = Temp::new();
    let store = temp.store();
    let wal = store.join("journal.wal");
    {
        let engine = open(&store);
        engine.commit(vec![put(b"a", b"first")]).unwrap();
    }
    let clean_len = fs::metadata(&wal).unwrap().len();
    {
        let mut file = OpenOptions::new().append(true).open(&wal).unwrap();
        file.write_all(b"WWL1\x30").unwrap();
        file.sync_all().unwrap();
    }
    let audit = audit_store(&store, AuditOptions::default()).unwrap();
    assert_eq!(audit.incomplete_tail_bytes, 5);
    assert_eq!(fs::metadata(&wal).unwrap().len(), clean_len + 5);
    {
        let engine = open(&store);
        assert_eq!(engine.stats().unwrap().journal.recovered_tail_bytes, 5);
        assert_eq!(fs::metadata(&wal).unwrap().len(), clean_len);
        assert_eq!(engine.commit(vec![put(b"b", b"second")]).unwrap(), 2);
    }
    assert_eq!(open(&store).get(ReadRequest::Latest, b"b").unwrap(), present(2, b"second"));
}

#[test]
fn recovery_refuses_corrupt_committed_value_and_writer_lock_is_exclusive() {
    let temp = Temp::new();
    let store = temp.store();
    let ref_info;
    {
        let engine = open(&store);
        assert!(matches!(Engine::open(&store, Options::default()), Err(Error::Busy(_))));
        assert!(matches!(audit_store(&store, AuditOptions::default()), Err(Error::Busy(_))));
        engine.commit(vec![put(b"bound", b"payload")]).unwrap();
        ref_info = engine.history(ReadRequest::Latest, b"bound", 1).unwrap()[0].reference.unwrap();
    }
    let path = store.join(format!("values/{:020}.vlog", ref_info.segment));
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(ref_info.offset + 8 + 16 + 5)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    assert!(matches!(Engine::open(&store, Options::default()), Err(Error::Corrupt(_))));
    assert!(audit_store(&store, AuditOptions::default()).unwrap().invalid_findings > 0);
}

#[test]
fn cold_backup_round_trips_live_and_deleted_values() {
    let temp = Temp::new();
    let store = temp.store();
    let exported = temp.0.join("archive.wwb");
    let restored = temp.0.join("restored-store");
    {
        let engine = open(&store);
        engine.commit(vec![put(b"a", b"old"), put(b"b", b"keep")]).unwrap();
        engine.flush().unwrap();
        engine.commit(vec![delete(b"a")]).unwrap();
    }
    let report = backup_store(&store, &exported).unwrap();
    assert!(report.members >= 4);
    assert_eq!(restore_store(&exported, &restored).unwrap(), report);
    let engine = open(&restored);
    assert_eq!(engine.get(ReadRequest::Latest, b"a").unwrap(), ValueStatus::Deleted { version: 2 });
    assert_eq!(engine.get(ReadRequest::Latest, b"b").unwrap(), present(1, b"keep"));
    assert_eq!(engine.commit(vec![put(b"c", b"new")]).unwrap(), 3);
}
