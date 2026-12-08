#![cfg(unix)]

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use walweave::recovery::{
    audit_store, backup_store, restore_store, salvage_key, salvage_scan, AuditOptions, Engine,
    Options, SalvageStatus,
};
use walweave::snapshot::{ReadRequest, ScanRequest, ValueStatus};
use walweave::value::ReadFault;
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
fn salvage_reports_healthy_values_and_deletions_without_touching_files() {
    let temp = Temp::new();
    let store = temp.store();
    let before;
    {
        let engine = open(&store);
        engine.commit(vec![put(b"a", b"alpha"), put(b"b", b"beta")]).unwrap();
        engine.flush().unwrap();
        engine.commit(vec![delete(b"a"), put(b"c", b"")]).unwrap();
        before = snapshot_tree(&store);
    }

    let key = salvage_key(&store, b"a").unwrap();
    assert_eq!(key.sequence, 2);
    assert_eq!(key.entry.status, SalvageStatus::Deleted);
    assert!(key.entry.reference.is_none());
    assert!(key.entry.bytes.is_none());
    assert!(key.entry.fault.is_none());

    let healthy = salvage_key(&store, b"b").unwrap();
    assert_eq!(healthy.entry.status, SalvageStatus::Healthy);
    assert_eq!(healthy.entry.bytes.as_deref(), Some(&b"beta"[..]));
    assert!(healthy.entry.reference.is_some());

    let empty = salvage_key(&store, b"c").unwrap();
    assert_eq!(empty.entry.status, SalvageStatus::Healthy);
    assert_eq!(empty.entry.bytes.as_deref(), Some(&[][..]));

    let absent = salvage_key(&store, b"zzz").unwrap();
    assert_eq!(absent.entry.status, SalvageStatus::Absent);
    assert_eq!(absent.sequence, 2);

    let report = salvage_scan(&store).unwrap();
    assert_eq!(report.sequence, 2);
    let statuses: Vec<_> = report
        .entries
        .iter()
        .map(|entry| (entry.key.clone(), entry.status))
        .collect();
    assert_eq!(
        statuses,
        vec![
            (b"a".to_vec(), SalvageStatus::Deleted),
            (b"b".to_vec(), SalvageStatus::Healthy),
            (b"c".to_vec(), SalvageStatus::Healthy),
        ]
    );
    assert_eq!(report.counters.keys, 3);
    assert_eq!(report.counters.healthy, 2);
    assert_eq!(report.counters.deleted, 1);
    assert_eq!(snapshot_tree(&store), before);
}

#[test]
fn salvage_distinguishes_missing_file_from_unreadable_and_keeps_other_keys() {
    let temp = Temp::new();
    let store = temp.store();
    let missing_ref;
    let damaged_ref;
    {
        let engine = open(&store);
        // A seed record starts segment 1; every later 5 KiB value exceeds the
        // 4 KiB target and rotates onto its own fresh segment. The two damaged
        // references therefore own distinct files, while the surviving "fine"
        // frame shares no file with either rehearsed fault.
        let big = vec![7u8; 5000];
        engine.commit(vec![put(b"seed", b"boot")]).unwrap();
        engine.commit(vec![put(b"gone", &big)]).unwrap();
        engine.commit(vec![put(b"bound", &big)]).unwrap();
        engine.commit(vec![put(b"fine", b"intact")]).unwrap();
        missing_ref = engine.history(ReadRequest::Latest, b"gone", 1).unwrap()[0]
            .reference
            .unwrap();
        damaged_ref = engine.history(ReadRequest::Latest, b"bound", 1).unwrap()[0]
            .reference
            .unwrap();
        assert_ne!(missing_ref.segment, damaged_ref.segment);
    }

    // Fault one: remove the whole segment backing an old version's frame.
    let missing_path = store.join(format!("values/{:020}.vlog", missing_ref.segment));
    fs::remove_file(&missing_path).unwrap();

    // Fault two: flip one payload byte inside an otherwise present frame. The
    // frame checksum no longer validates, so the record cannot be decoded to
    // the point where its identity could be compared: the salvage verdict for
    // this class of damage is `unreadable`. A checksum-valid frame whose owner
    // disagrees with the reference is exercised by the value-store unit tests.
    let damaged_path = store.join(format!("values/{:020}.vlog", damaged_ref.segment));
    let mut file = OpenOptions::new().write(true).open(&damaged_path).unwrap();
    file.seek(SeekFrom::Start(damaged_ref.offset + 8 + 16 + 5)).unwrap();
    file.write_all(b"X").unwrap();
    file.sync_all().unwrap();
    drop(file);

    let before = snapshot_tree(&store);

    let missing = salvage_key(&store, b"gone").unwrap();
    assert_eq!(missing.entry.status, SalvageStatus::MissingFile);
    assert!(matches!(
        missing.entry.fault.as_ref().unwrap(),
        ReadFault::MissingFile { segment, .. } if *segment == missing_ref.segment
    ));
    assert!(missing.entry.bytes.is_none());
    assert_eq!(missing.entry.reference, Some(missing_ref));

    let damaged = salvage_key(&store, b"bound").unwrap();
    assert_eq!(damaged.entry.status, SalvageStatus::Unreadable);
    assert!(matches!(
        damaged.entry.fault.as_ref().unwrap(),
        ReadFault::Unreadable { segment, offset, .. }
            if *segment == damaged_ref.segment && *offset == damaged_ref.offset
    ));
    assert_eq!(damaged.entry.reference, Some(damaged_ref));

    // A healthy key on the same store remains fully readable.
    let fine = salvage_key(&store, b"fine").unwrap();
    assert_eq!(fine.entry.status, SalvageStatus::Healthy);
    assert_eq!(fine.entry.bytes.as_deref(), Some(&b"intact"[..]));

    // The full scan does not stop at either damaged record.
    let report = salvage_scan(&store).unwrap();
    let by_key: std::collections::BTreeMap<_, _> = report
        .entries
        .iter()
        .map(|entry| (entry.key.clone(), entry.status))
        .collect();
    assert_eq!(by_key.get(&b"gone"[..]), Some(&SalvageStatus::MissingFile));
    assert_eq!(by_key.get(&b"bound"[..]), Some(&SalvageStatus::Unreadable));
    assert_eq!(by_key.get(&b"fine"[..]), Some(&SalvageStatus::Healthy));
    assert_eq!(by_key.get(&b"seed"[..]), Some(&SalvageStatus::Healthy));
    assert_eq!(report.counters.missing_file, 1);
    assert_eq!(report.counters.unreadable, 1);
    assert_eq!(report.counters.healthy, 2);

    // Salvage is strictly read-only: no file content or directory layout changed.
    assert_eq!(snapshot_tree(&store), before);

    // The operational open path still rejects the damaged committed references.
    assert!(matches!(Engine::open(&store, Options::default()), Err(Error::Corrupt(_))));
    // And nothing about salvage repaired or removed anything.
    assert_eq!(snapshot_tree(&store), before);
}

#[test]
fn salvage_needs_an_idle_store_and_rejects_bad_keys() {
    let temp = Temp::new();
    let store = temp.store();
    let engine = open(&store);
    engine.commit(vec![put(b"a", b"x")]).unwrap();
    assert!(matches!(salvage_key(&store, b"a"), Err(Error::Busy(_))));
    assert!(matches!(salvage_scan(&store), Err(Error::Busy(_))));
    drop(engine);
    assert!(matches!(salvage_key(&store, b""), Err(Error::Invalid(_))));
    let reopened = salvage_key(&store, b"a").unwrap();
    assert_eq!(reopened.entry.status, SalvageStatus::Healthy);
}

fn snapshot_tree(root: &Path) -> Vec<(PathBuf, u64, Vec<u8>)> {
    let mut entries = Vec::new();
    collect_files(root, &mut entries);
    entries.sort();
    entries
}

fn collect_files(dir: &Path, entries: &mut Vec<(PathBuf, u64, Vec<u8>)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let metadata = entry.metadata().unwrap();
        if metadata.is_dir() {
            collect_files(&path, entries);
        } else {
            entries.push((
                path.strip_prefix(dir.parent().unwrap()).unwrap().to_path_buf(),
                metadata.len(),
                fs::read(&path).unwrap(),
            ));
        }
    }
}
