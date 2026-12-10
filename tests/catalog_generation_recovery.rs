#![cfg(unix)]

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use walweave::recovery::{recover_store, Engine, Options, RecoveryReport};
use walweave::snapshot::{ReadRequest, ValueStatus};
use walweave::{Error, Mutation};

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        static ID: AtomicU64 = AtomicU64::new(0);
        let id = ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "walweave-catrec-{}-{id}",
            std::process::id()
        ));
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
    Engine::open(
        path,
        Options { segment_target: 4096, ..Options::default() },
    )
    .unwrap()
}

fn open_expect_corrupt(path: &Path) -> Error {
    match Engine::open(path, Options::default()) {
        Err(error) => {
            assert!(
                matches!(error, Error::Corrupt(_)),
                "expected Corrupt refusal, got {error:?} ({})",
                error.code()
            );
            error
        }
        Ok(_) => panic!("store should refuse to start"),
    }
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

/// Flip one payload byte of `index/CURRENT` so its frame checksum fails.
/// Returns the corrupted file bytes for scene-preservation checks.
fn corrupt_current(store: &Path) -> Vec<u8> {
    let current = store.join("index/CURRENT");
    let mut file = OpenOptions::new().read(true).write(true).open(&current).unwrap();
    file.seek(SeekFrom::Start(12)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    file.seek(SeekFrom::Start(12)).unwrap();
    file.write_all(&[byte[0] ^ 0xFF]).unwrap();
    file.sync_all().unwrap();
    fs::read(&current).unwrap()
}

/// Build the headline timeline: three delta flushes (generations 1..=3) with a
/// proven previous generation at gen 2, plus confirmed overwrites/deletes after
/// the latest checkpoint. The latest catalog is then corrupted.
fn build_recoverable_scenario(store: &Path) {
    let engine = open(store);
    assert_eq!(engine.commit(vec![put(b"a", b"gen1-a")]).unwrap(), 1);
    assert_eq!(engine.flush().unwrap().generation, 1);

    assert_eq!(
        engine.commit(vec![put(b"a", b"gen2-a"), put(b"b", b"bee")]).unwrap(),
        2
    );
    assert_eq!(engine.flush().unwrap().generation, 2);

    assert_eq!(
        engine
            .commit(vec![put(b"a", b"gen3-a"), delete(b"b"), put(b"c", b"sea")])
            .unwrap(),
        3
    );
    assert_eq!(engine.flush().unwrap().generation, 3);

    // Confirmed writes that exist only in the journal past the latest catalog.
    assert_eq!(
        engine
            .commit(vec![put(b"a", b"final-a"), delete(b"c"), put(b"d", b"dee")])
            .unwrap(),
        4
    );
    drop(engine);

    assert!(store.join("index/CURRENT.prev").is_file());
}

fn assert_recovered_data(engine: &Engine) {
    assert_eq!(engine.get(ReadRequest::Latest, b"a").unwrap(), present(4, b"final-a"));
    assert_eq!(
        engine.get(ReadRequest::Latest, b"b").unwrap(),
        ValueStatus::Deleted { version: 3 }
    );
    assert_eq!(
        engine.get(ReadRequest::Latest, b"c").unwrap(),
        ValueStatus::Deleted { version: 4 }
    );
    assert_eq!(engine.get(ReadRequest::Latest, b"d").unwrap(), present(4, b"dee"));

    let history = engine.history(ReadRequest::Latest, b"a", 10).unwrap();
    let sequences: Vec<u64> = history.iter().map(|version| version.sequence).collect();
    assert_eq!(sequences, vec![4, 3, 2, 1]);
}

#[test]
fn corrupted_latest_catalog_recovers_previous_generation_and_keeps_writing() {
    let temp = Temp::new();
    let store = temp.store();
    build_recoverable_scenario(&store);
    let original_current = fs::read(store.join("index/CURRENT")).unwrap();
    let corrupted = corrupt_current(&store);
    assert_ne!(original_current, corrupted);

    let engine = Engine::open(
        &store,
        Options { segment_target: 4096, ..Options::default() },
    )
    .expect("previous-generation recovery should succeed");
    let report: &RecoveryReport = engine
        .recovery_report()
        .expect("opening a corrupted catalog must produce a recovery report");
    assert!(report.recovered);
    assert_eq!(report.previous_generation, 2);
    assert_eq!(report.catalog_generation, 3);
    assert_eq!(report.replayed_records, 2); // seq 3 batch + seq 4 batch
    assert_eq!(report.sequence, 4);
    assert!(report.quarantined_catalog.is_some());
    assert!(store.join("index/quarantine").is_dir());

    assert_recovered_data(&engine);

    // The recovered store accepts new commits with the correct next sequence.
    assert_eq!(engine.commit(vec![put(b"e", b"next")]).unwrap(), 5);
    let checkpoint = engine.flush().unwrap();
    assert_eq!(checkpoint.generation, 4);
    drop(engine);

    // Reopening after the repair checkpoint needs no recovery and keeps every
    // later overwrite and delete, plus the new write.
    let reopened = open(&store);
    assert!(reopened.recovery_report().is_none());
    assert_recovered_data(&reopened);
    assert_eq!(reopened.get(ReadRequest::Latest, b"e").unwrap(), present(5, b"next"));
    assert_eq!(
        reopened.commit(vec![put(b"a", b"after-reopen")]).unwrap(),
        6
    );
    drop(reopened);

    // The last acknowledged write is durable across another restart.
    let again = open(&store);
    assert_eq!(again.get(ReadRequest::Latest, b"a").unwrap(), present(6, b"after-reopen"));
    assert_eq!(again.get(ReadRequest::Latest, b"b").unwrap(), ValueStatus::Deleted { version: 3 });
    assert_eq!(again.get(ReadRequest::Latest, b"c").unwrap(), ValueStatus::Deleted { version: 4 });
}

#[test]
fn recover_store_api_reports_and_repairs() {
    let temp = Temp::new();
    let store = temp.store();
    build_recoverable_scenario(&store);
    corrupt_current(&store);

    let report = recover_store(&store).expect("explicit recovery should succeed");
    assert!(report.recovered);
    assert_eq!(report.previous_generation, 2);
    assert_eq!(report.sequence, 4);

    let engine = open(&store);
    assert!(engine.recovery_report().is_none());
    assert_recovered_data(&engine);
    drop(engine);

    // A healthy store reports recovered=false instead of erroring.
    let healthy = recover_store(&store).unwrap();
    assert!(!healthy.recovered);
}

#[test]
fn recovery_refuses_when_previous_run_artifact_is_missing_and_preserves_scene() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        engine.commit(vec![put(b"a", b"one")]).unwrap();
        assert_eq!(engine.flush().unwrap().generation, 1);
        engine.commit(vec![put(b"a", b"two"), put(b"b", b"x")]).unwrap();
        assert_eq!(engine.flush().unwrap().generation, 2);
        drop(engine);
    }

    // The previous generation (CURRENT.prev = generation 1) requires run 1.
    fs::remove_file(store.join("index/00000000000000000001.sst")).unwrap();
    let corrupted_bytes = corrupt_current(&store);

    let error = open_expect_corrupt(&store);
    assert!(error.to_string().contains("previous-generation") || error.to_string().contains("run 1"));

    // Scene preservation: the damaged CURRENT is untouched, the missing run is
    // not recreated, and no quarantine/repair directory was produced.
    assert_eq!(fs::read(store.join("index/CURRENT")).unwrap(), corrupted_bytes);
    assert!(!store.join("index/00000000000000000001.sst").exists());
    assert!(!store.join("index/quarantine").exists());

    // The store keeps refusing on every subsequent attempt.
    open_expect_corrupt(&store);
    assert_eq!(fs::read(store.join("index/CURRENT")).unwrap(), corrupted_bytes);
}

#[test]
fn recovery_refuses_when_confirmed_journal_writes_cannot_be_caught_up() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        engine.commit(vec![put(b"a", b"one")]).unwrap();
        engine.flush().unwrap();
        engine.commit(vec![put(b"a", b"two"), put(b"b", b"x")]).unwrap();
        engine.flush().unwrap();
        drop(engine);
    }
    let corrupted_catalog = corrupt_current(&store);

    // Corrupt the final journal frame's stored checksum (the seq-2 transaction
    // that the previous generation's watermark still needs to replay).
    let wal = store.join("journal.wal");
    let len = fs::metadata(&wal).unwrap().len();
    let mut wal_file = OpenOptions::new().read(true).write(true).open(&wal).unwrap();
    wal_file.seek(SeekFrom::Start(len - 1)).unwrap();
    let mut last = [0u8; 1];
    wal_file.read_exact(&mut last).unwrap();
    let damaged = last[0] ^ 0xFF;
    wal_file.seek(SeekFrom::Start(len - 1)).unwrap();
    wal_file.write_all(&[damaged]).unwrap();
    wal_file.sync_all().unwrap();
    drop(wal_file);

    let error = open_expect_corrupt(&store);
    assert!(error.to_string().contains("catch up") || error.to_string().contains("checksum"));

    // Nothing was truncated, rewritten or quarantined.
    assert_eq!(fs::read(store.join("index/CURRENT")).unwrap(), corrupted_catalog);
    let bytes = fs::read(&wal).unwrap();
    assert_eq!(*bytes.last().unwrap(), damaged);
    assert!(!store.join("index/quarantine").exists());
}

#[test]
fn recovery_refuses_when_no_previous_catalog_exists() {
    let temp = Temp::new();
    let store = temp.store();
    build_recoverable_scenario(&store);
    fs::remove_file(store.join("index/CURRENT.prev")).unwrap();
    let corrupted = corrupt_current(&store);

    let error = open_expect_corrupt(&store);
    assert!(error.to_string().contains("previous-generation catalog"));
    assert_eq!(fs::read(store.join("index/CURRENT")).unwrap(), corrupted);
    assert!(!store.join("index/quarantine").exists());
}

#[test]
fn recovery_without_any_flush_replays_the_entire_journal() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        assert_eq!(engine.commit(vec![put(b"a", b"first")]).unwrap(), 1);
        assert_eq!(
            engine.commit(vec![put(b"a", b"second"), delete(b"b"), put(b"c", b"")]).unwrap(),
            2
        );
        drop(engine);
    }
    // The initial open already published the generation-0 catalog as CURRENT
    // and retained it as CURRENT.prev; no flush ever produced a run.
    assert!(store.join("index/CURRENT.prev").is_file());
    corrupt_current(&store);

    let engine = Engine::open(&store, Options::default()).expect("gen-0 previous generation recovers");
    let report = engine.recovery_report().expect("recovery report");
    assert!(report.recovered);
    assert_eq!(report.previous_generation, 0);
    assert_eq!(report.sequence, 2);
    assert_eq!(engine.get(ReadRequest::Latest, b"a").unwrap(), present(2, b"second"));
    assert_eq!(engine.get(ReadRequest::Latest, b"b").unwrap(), ValueStatus::Deleted { version: 2 });
    assert_eq!(engine.get(ReadRequest::Latest, b"c").unwrap(), present(2, b""));
    assert_eq!(engine.commit(vec![put(b"d", b"third")]).unwrap(), 3);
    drop(engine);

    let reopened = open(&store);
    assert_eq!(reopened.get(ReadRequest::Latest, b"a").unwrap(), present(2, b"second"));
    assert_eq!(reopened.get(ReadRequest::Latest, b"d").unwrap(), present(3, b"third"));
}

#[test]
fn truncated_current_is_recovered_from_previous_generation() {
    let temp = Temp::new();
    let store = temp.store();
    build_recoverable_scenario(&store);
    let current = store.join("index/CURRENT");
    let original_len = fs::metadata(&current).unwrap().len();
    {
        let file = OpenOptions::new().write(true).open(&current).unwrap();
        file.set_len(20).unwrap();
        file.sync_all().unwrap();
    }
    assert!(original_len > 20);

    let engine = Engine::open(&store, Options::default()).expect("truncated catalog should recover");
    let report = engine.recovery_report().unwrap();
    assert!(report.recovered);
    assert_eq!(report.previous_generation, 2);
    assert_recovered_data(&engine);
    assert_eq!(engine.commit(vec![put(b"f", b"go")]).unwrap(), 5);
}

#[test]
fn recover_cli_repairs_corrupted_store() {
    let temp = Temp::new();
    let store = temp.store();
    build_recoverable_scenario(&store);
    corrupt_current(&store);

    let binary = env!("CARGO_BIN_EXE_walweave");
    let output = Command::new(binary)
        .args(["recover", "--db"])
        .arg(&store)
        .output()
        .expect("run walweave recover");
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("OK RECOVER previous_generation=2 catalog_generation=3"),
        "unexpected output: {stdout}"
    );

    // The CLI repair left a fully usable store.
    let engine = open(&store);
    assert_recovered_data(&engine);
    assert_eq!(engine.commit(vec![put(b"z", b"cli")]).unwrap(), 5);
}

#[test]
fn recover_cli_reports_healthy_store() {
    let temp = Temp::new();
    let store = temp.store();
    {
        let engine = open(&store);
        engine.commit(vec![put(b"a", b"ok")]).unwrap();
        drop(engine);
    }
    let binary = env!("CARGO_BIN_EXE_walweave");
    let output = Command::new(binary)
        .args(["recover", "--db"])
        .arg(&store)
        .output()
        .expect("run walweave recover");
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("OK CATALOG_HEALTHY"), "unexpected output: {stdout}");
}
