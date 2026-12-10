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
fn named_read_point_survives_reopen_and_pins_until_released() {
    let temp = Temp::new();
    let store = temp.store();
    let original = vec![9u8; 1200];
    let replacement = vec![4u8; 1200];
    let snapshot;
    {
        let engine = open(&store);
        engine.commit(vec![put(b"key", &original)]).unwrap();
        snapshot = engine.save_snapshot(b"keep").unwrap();
        assert_eq!(snapshot.sequence, 1);
        engine.rotate().unwrap();
        engine.commit(vec![put(b"key", &replacement)]).unwrap();
        // Duplicate save is rejected and leaves the original point readable.
        assert!(matches!(engine.save_snapshot(b"keep"), Err(Error::Conflict(_))));
        assert_eq!(engine.get(ReadRequest::Snapshot(snapshot.token), b"key").unwrap(), present(1, &original));
        // Cleaning while the name is live keeps its old version.
        let report = engine.clean(8).unwrap();
        assert!(report.segments_pinned >= 1);
        assert_eq!(engine.get(ReadRequest::Snapshot(snapshot.token), b"key").unwrap(), present(1, &original));
    }
    let reopened = open(&store);
    let live = reopened.snapshots().unwrap();
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].name.as_deref(), Some(&b"keep"[..]));
    assert_eq!(live[0].sequence, 1);
    assert_eq!(reopened.get(ReadRequest::Snapshot(live[0].token), b"key").unwrap(), present(1, &original));
    // Duplicate save still rejected after reopen; original remains usable.
    assert!(matches!(reopened.save_snapshot(b"keep"), Err(Error::Conflict(_))));
    assert_eq!(reopened.get(ReadRequest::Latest, b"key").unwrap(), present(2, &replacement));
    // Release forgets the name; its exclusive old files are reclaimed.
    reopened.release_snapshot(b"keep").unwrap();
    assert!(matches!(
        reopened.get(ReadRequest::Snapshot(live[0].token), b"key"),
        Err(Error::Missing(_))
    ));
    let cleaned = reopened.clean(8).unwrap();
    assert!(cleaned.segments_removed >= 1);
    assert_eq!(reopened.get(ReadRequest::Latest, b"key").unwrap(), present(2, &replacement));
    drop(reopened);
    // A later reopen cannot resolve the released name.
    let after = open(&store);
    assert!(after.snapshots().unwrap().is_empty());
    assert_eq!(after.get(ReadRequest::Latest, b"key").unwrap(), present(2, &replacement));
}

#[test]
fn released_name_is_absent_after_reopen() {
    let temp = Temp::new();
    let store = temp.store();
    let value = vec![7u8; 500];
    {
        let engine = open(&store);
        engine.commit(vec![put(b"k", &value)]).unwrap();
        engine.save_snapshot(b"point").unwrap();
        engine.commit(vec![put(b"k", b"after")]).unwrap();
        engine.release_snapshot(b"point").unwrap();
        assert_eq!(engine.snapshots().unwrap().len(), 0);
    }
    let engine = open(&store);
    assert!(engine.snapshots().unwrap().is_empty());
    assert_eq!(engine.get(ReadRequest::Latest, b"k").unwrap(), present(2, b"after"));
}

#[test]
fn backup_restore_preserves_named_read_points() {
    let temp = Temp::new();
    let store = temp.store();
    let exported = temp.0.join("archive.wwb");
    let restored = temp.0.join("restored-store");
    let original = vec![3u8; 900];
    {
        let engine = open(&store);
        engine.commit(vec![put(b"k", &original)]).unwrap();
        engine.save_snapshot(b"kept").unwrap();
        engine.commit(vec![put(b"k", b"new")]).unwrap();
        engine.flush().unwrap();
    }
    let report = backup_store(&store, &exported).unwrap();
    assert!(report.members >= 5);
    assert_eq!(restore_store(&exported, &restored).unwrap(), report);
    let engine = open(&restored);
    let points = engine.snapshots().unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].name.as_deref(), Some(&b"kept"[..]));
    assert_eq!(engine.get(ReadRequest::Snapshot(points[0].token), b"k").unwrap(), present(1, &original));
    assert_eq!(engine.get(ReadRequest::Latest, b"k").unwrap(), present(2, b"new"));
}

#[test]
fn empty_store_named_point_reads_absent_then_tracks_writes() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        let empty = engine.save_snapshot(b"empty").unwrap();
        assert_eq!(empty.sequence, 0);
        assert_eq!(engine.get(ReadRequest::Snapshot(empty.token), b"k").unwrap(), ValueStatus::Absent);
        engine.commit(vec![put(b"k", b"v")]).unwrap();
        assert_eq!(engine.get(ReadRequest::Snapshot(empty.token), b"k").unwrap(), ValueStatus::Absent);
    }
    let engine = open(&store);
    let points = engine.snapshots().unwrap();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].sequence, 0);
    assert_eq!(engine.get(ReadRequest::Snapshot(points[0].token), b"k").unwrap(), ValueStatus::Absent);
    assert_eq!(engine.get(ReadRequest::Latest, b"k").unwrap(), present(1, b"v"));
}
