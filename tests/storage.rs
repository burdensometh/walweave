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
        let first = engine.clean(5).unwrap();
        assert_eq!(first.segments_pinned, 1);
        assert_eq!(first.segments_removed, 0);
        assert_eq!(engine.get(ReadRequest::Snapshot(read.token), b"pin").unwrap(), present(1, b"first"));
        engine.close_snapshot(read.token).unwrap();
        let second = engine.clean(5).unwrap();
        assert_eq!(second.segments_removed, 1);
        assert_eq!(second.records_relocated, 1);
        assert!(!store.join("values/00000000000000000001.vlog").exists());
    }
    let reopened = open(&store);
    assert_eq!(reopened.get(ReadRequest::Latest, b"pin").unwrap(), present(2, b"second"));
    assert_eq!(reopened.get(ReadRequest::Latest, b"keep").unwrap(), present(1, &kept));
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

#[test]
fn cleaning_compresses_moved_values_and_keeps_both_read_points() {
    let temp = Temp::new();
    let store = temp.store();
    let pattern = |seed: u8| vec![seed; 1200];
    let (pin, cold) = (pattern(0x11), pattern(0x22));
    let snapshot;
    let freed;
    {
        let engine = open(&store);
        // Segment 0: the version an old read point will retain.
        engine.commit(vec![put(b"pin", &pin)]).unwrap();
        engine.rotate().unwrap();
        snapshot = engine.open_snapshot().unwrap();
        // Segment 1: a newer pin value, later overwritten.
        engine.commit(vec![put(b"pin", &pin)]).unwrap();
        engine.rotate().unwrap();
        // Segment 2: a live cold value sharing its segment with dead bytes.
        engine.commit(vec![put(b"cold", &cold), put(b"junk", b"first")]).unwrap();
        engine.rotate().unwrap();
        // Segment 3: overwrites the junk record, leaving space to reclaim.
        engine.commit(vec![put(b"junk", b"second")]).unwrap();

        let report = engine.clean(5).unwrap();
        assert!(report.segments_removed >= 1, "{report:?}");
        assert!(report.bytes_after < report.bytes_before, "{report:?}");
        assert!(report.bytes_freed > 0, "{report:?}");
        freed = report.bytes_freed;
        assert_eq!(
            engine.get(ReadRequest::Snapshot(snapshot.token), b"pin").unwrap(),
            present(1, &pin)
        );
        assert_eq!(engine.get(ReadRequest::Latest, b"pin").unwrap(), present(2, &pin));
        assert_eq!(engine.get(ReadRequest::Latest, b"cold").unwrap(), present(3, &cold));
        let history = engine.history(ReadRequest::Latest, b"cold", 1).unwrap();
        assert!(history[0].reference.unwrap().packed());
    }
    assert!(freed > 0);
    let reopened = open(&store);
    assert_eq!(reopened.get(ReadRequest::Latest, b"pin").unwrap(), present(2, &pin));
    assert_eq!(reopened.get(ReadRequest::Latest, b"cold").unwrap(), present(3, &cold));
    assert_eq!(reopened.get(ReadRequest::Latest, b"junk").unwrap(), present(4, b"second"));
    // The snapshot held during cleaning retains pin version 1 in addition to
    // the three current values.
    assert_eq!(reopened.verify().unwrap().references, 4);
    drop(reopened);
    let audit = audit_store(&store, AuditOptions::default()).unwrap();
    assert_eq!(audit.invalid_findings, 0);
    assert!(audit.physical_value_bytes > 0);
    assert!(audit.physical_value_bytes < audit.allocated_value_bytes);
}

#[test]
fn reopen_reads_mixed_literal_and_packed_segments_after_interrupt() {
    let temp = Temp::new();
    let store = temp.store();
    let pattern = |seed: u8| vec![seed; 1200];
    let cold = pattern(0x33);
    let relocated;
    {
        let engine = open(&store);
        engine.commit(vec![put(b"cold", &cold), put(b"junk", b"first")]).unwrap();
        engine.rotate().unwrap();
        engine.commit(vec![put(b"junk", b"second")]).unwrap();
        // The store is dropped without a further checkpoint; the durable
        // relocation journal frame must carry the packed copy.
        let report = engine.clean(5).unwrap();
        assert!(report.segments_removed >= 1);
        relocated = engine.history(ReadRequest::Latest, b"cold", 1).unwrap();
    }
    let engine = open(&store);
    assert_eq!(engine.get(ReadRequest::Latest, b"cold").unwrap(), present(1, &cold));
    assert_eq!(engine.get(ReadRequest::Latest, b"junk").unwrap(), present(2, b"second"));
    let history = engine.history(ReadRequest::Latest, b"cold", 1).unwrap();
    assert_eq!(relocated[0].reference, history[0].reference);
    assert!(history[0].reference.unwrap().packed());
    assert_eq!(engine.verify().unwrap().references, 2);
    drop(engine);
    let audit = audit_store(&store, AuditOptions::default()).unwrap();
    assert_eq!(audit.invalid_findings, 0);
    assert!(audit.physical_value_bytes < audit.allocated_value_bytes);
}


