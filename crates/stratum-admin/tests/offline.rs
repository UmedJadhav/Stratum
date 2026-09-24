use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use stratum_admin::{Boundary, Error, Limits, backup, inspect, restore};
use stratum_engine::{Engine, Options, Stage};
static ID: AtomicU64 = AtomicU64::new(0);
fn root(name: &str) -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "admin-{name}-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        ID.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).unwrap();
    path
}
fn options() -> Options {
    Options {
        flush_entries: 4,
        ..Options::default()
    }
}
fn fixture(path: &Path) -> (BTreeMap<Vec<u8>, Option<Vec<u8>>>, u64) {
    let mut engine = Engine::open(path, options()).unwrap();
    let mut oracle = BTreeMap::new();
    // Deterministic seed, repeated keys, live values and explicit tombstones.
    let mut seed = 0x24_5eed_u64;
    for n in 0..72 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let key = format!("key-{:02}", (seed >> 32) % 13).into_bytes();
        if n % 5 == 0 {
            engine.delete(&key).unwrap();
            oracle.insert(key, None);
        } else {
            let value = format!("value-{n}").into_bytes();
            engine.put(&key, &value).unwrap();
            oracle.insert(key, Some(value));
        }
        if n == 31 {
            engine.flush().unwrap();
            let ids: Vec<_> = engine.table_info().iter().map(|t| t.id).collect();
            engine.compact_selected(&ids).unwrap();
        }
    }
    engine.flush().unwrap();
    engine.delete(b"key-00").unwrap();
    oracle.insert(b"key-00".to_vec(), None);
    let sequence = engine.last_sequence();
    (oracle, sequence)
}
fn assert_oracle(path: &Path, oracle: &BTreeMap<Vec<u8>, Option<Vec<u8>>>, sequence: u64) {
    for _ in 0..2 {
        let mut engine = Engine::open(path, options()).unwrap();
        assert_eq!(engine.last_sequence(), sequence);
        for (key, value) in oracle {
            assert_eq!(
                &engine.get(key).unwrap(),
                value,
                "{}",
                String::from_utf8_lossy(key)
            );
        }
        assert_eq!(engine.get(b"never-written").unwrap(), None);
    }
    {
        let mut engine = Engine::open(path, options()).unwrap();
        assert_eq!(
            engine.put(b"after-restore", b"durable").unwrap(),
            sequence + 1
        );
    }
    let mut engine = Engine::open(path, options()).unwrap();
    assert_eq!(
        engine.get(b"after-restore").unwrap(),
        Some(b"durable".to_vec())
    );
}
fn tree(path: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(path)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}
#[test]
fn generations_compaction_oracle_and_subsequent_write_restart() {
    let root = root("oracle");
    let db = root.join("db");
    let (oracle, sequence) = fixture(&db);
    fs::write(db.join("operator-note"), b"keep").unwrap();
    fs::write(db.join("00000000000000999999.sst"), b"orphan ignored").unwrap();
    let before = tree(&db);
    let report = inspect(&db, Limits::default()).unwrap();
    assert_eq!(report.catalog_version, 2);
    assert_eq!(report.last_sequence, sequence);
    assert!(report.excluded_entries >= 2);
    assert!(report.table_records > 0 && report.wal_records > 0);
    let copy = root.join("backup");
    backup(&db, &copy, Limits::default()).unwrap();
    assert_eq!(tree(&db), before);
    assert!(!copy.join("operator-note").exists());
    // A later source write must not appear in the earlier backup cut.
    {
        Engine::open(&db, options())
            .unwrap()
            .put(b"later-source", b"absent-from-backup")
            .unwrap();
    }
    for n in 0..2 {
        let restored = root.join(format!("restored-{n}"));
        restore(&copy, &restored, Limits::default()).unwrap();
        assert_oracle(&restored, &oracle, sequence);
        assert_eq!(
            Engine::open(&restored, options())
                .unwrap()
                .get(b"later-source")
                .unwrap(),
            None
        );
    }
    let report2 = inspect(&copy, Limits::default()).unwrap();
    assert_eq!(report.files, report2.files);
}
#[test]
fn actual_engine_lock_conflicts_and_lease_covers_entire_copy() {
    let root = root("lock");
    let db = root.join("db");
    let owner = Engine::open(&db, options()).unwrap();
    assert!(matches!(
        inspect(&db, Limits::default()),
        Err(Error::Locked(_))
    ));
    assert!(matches!(
        backup(&db, root.join("blocked"), Limits::default()),
        Err(Error::Locked(_))
    ));
    assert!(!root.join("blocked").exists());
    drop(owner);
    stratum_admin::backup_observed(&db, root.join("copy"), Limits::default(), |_| {
        assert!(matches!(
            Engine::open(&db, options()),
            Err(stratum_engine::Error::Locked)
        ));
        assert!(matches!(
            Engine::open(root.join("copy"), options()),
            Err(stratum_engine::Error::Locked)
        ));
        Ok(())
    })
    .unwrap();
}
#[test]
fn torn_wal_and_catalog_are_reported_without_trimming_and_backup_refuses() {
    for which in ["wal", "catalog"] {
        let root = root(which);
        let db = root.join("db");
        fixture(&db);
        let report = inspect(&db, Limits::default()).unwrap();
        let name = if which == "wal" {
            report
                .files
                .iter()
                .find(|f| f.name.ends_with(".wal"))
                .unwrap()
                .name
                .clone()
        } else {
            "CATALOG".into()
        };
        OpenOptions::new()
            .append(true)
            .open(db.join(&name))
            .unwrap()
            .write_all(b"torn")
            .unwrap();
        let before = tree(&db);
        let report = inspect(&db, Limits::default()).unwrap();
        assert_eq!(report.tails.len(), 1);
        assert_eq!(report.tails[0].trailing_bytes, 4);
        assert!(matches!(
            backup(&db, root.join("backup"), Limits::default()),
            Err(Error::TornTail)
        ));
        assert_eq!(before, tree(&db));
        assert!(!root.join("backup").exists());
    }
}
#[test]
fn corrupt_complete_frames_tables_and_missing_files_fail_without_source_mutation() {
    for which in ["wal", "sst", "catalog", "missing"] {
        let root = root(which);
        let db = root.join("db");
        fixture(&db);
        let report = inspect(&db, Limits::default()).unwrap();
        let name = match which {
            "catalog" => "CATALOG".to_string(),
            "wal" => report
                .files
                .iter()
                .find(|f| f.name.ends_with(".wal"))
                .unwrap()
                .name
                .clone(),
            _ => report
                .files
                .iter()
                .find(|f| f.name.ends_with(".sst"))
                .unwrap()
                .name
                .clone(),
        };
        if which == "missing" {
            fs::remove_file(db.join(&name)).unwrap();
        } else {
            let mut bytes = fs::read(db.join(&name)).unwrap();
            bytes[0] ^= 0x80;
            fs::write(db.join(&name), bytes).unwrap();
        }
        let before = tree(&db);
        assert!(inspect(&db, Limits::default()).is_err(), "{which}");
        assert!(backup(&db, root.join("copy"), Limits::default()).is_err());
        assert_eq!(before, tree(&db));
    }
}
fn rewrite_manifest(path: &Path, edit: impl FnOnce(String) -> String) {
    let text = fs::read_to_string(path.join("BACKUP")).unwrap();
    let (payload, _) = text.rsplit_once("manifest-crc ").unwrap();
    let payload = edit(payload.to_string());
    fs::write(
        path.join("BACKUP"),
        format!(
            "{payload}manifest-crc {:08x}\n",
            stratum_format::crc32(payload.as_bytes())
        ),
    )
    .unwrap();
}
#[test]
fn missing_damaged_backup_and_manifest_lengths_membership_compatibility_reject() {
    for mode in [
        "missing",
        "block",
        "length",
        "membership",
        "version",
        "profile",
        "crc",
        "path",
    ] {
        let root = root(mode);
        let db = root.join("db");
        fixture(&db);
        let copy = root.join("backup");
        let report = backup(&db, &copy, Limits::default()).unwrap();
        let sst = report
            .files
            .iter()
            .find(|f| f.name.ends_with(".sst"))
            .unwrap();
        match mode {
            "missing" => fs::remove_file(copy.join(&sst.name)).unwrap(),
            "block" => {
                let mut bytes = fs::read(copy.join(&sst.name)).unwrap();
                bytes[10] ^= 1;
                fs::write(copy.join(&sst.name), bytes).unwrap();
            }
            "length" => rewrite_manifest(&copy, |p| {
                p.replace(
                    &format!("file {} {} ", sst.name, sst.bytes),
                    &format!("file {} {} ", sst.name, sst.bytes + 1),
                )
            }),
            "membership" => rewrite_manifest(&copy, |p| {
                p.lines()
                    .filter(|l| !l.starts_with(&format!("file {} ", sst.name)))
                    .map(|l| format!("{l}\n"))
                    .collect()
            }),
            "version" => {
                rewrite_manifest(&copy, |p| p.replace("STRATUM-BACKUP 1", "STRATUM-BACKUP 9"))
            }
            "profile" => rewrite_manifest(&copy, |p| p.replace("single-v1", "sharded-v1")),
            "path" => rewrite_manifest(&copy, |p| p.replace(&sst.name, "../../outside")),
            _ => {
                OpenOptions::new()
                    .append(true)
                    .open(copy.join("BACKUP"))
                    .unwrap()
                    .write_all(b"garbage")
                    .unwrap();
            }
        }
        let before = tree(&copy);
        assert!(
            restore(&copy, root.join("restored"), Limits::default()).is_err(),
            "{mode}"
        );
        assert!(!root.join("restored").exists());
        assert_eq!(tree(&copy), before);
    }
}
#[test]
fn existing_destinations_limits_and_symlinks_are_rejected() {
    let root = root("paths");
    let db = root.join("db");
    fixture(&db);
    let existing = root.join("existing");
    fs::create_dir(&existing).unwrap();
    assert!(backup(&db, &existing, Limits::default()).is_err());
    assert_eq!(fs::read_dir(&existing).unwrap().count(), 0);
    assert!(backup(&db, &db, Limits::default()).is_err());
    assert!(
        inspect(
            &db,
            Limits {
                max_directory_entries: 1,
                ..Limits::default()
            }
        )
        .is_err()
    );
    assert!(
        inspect(
            &db,
            Limits {
                max_total_bytes: 1,
                ..Limits::default()
            }
        )
        .is_err()
    );
    assert!(
        inspect(
            &db,
            Limits {
                max_file_bytes: 1,
                ..Limits::default()
            }
        )
        .is_err()
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&db, root.join("alias")).unwrap();
        assert!(inspect(root.join("alias"), Limits::default()).is_err());
        let owner = db.join("OWNER");
        fs::rename(&owner, root.join("real-owner")).unwrap();
        std::os::unix::fs::symlink(root.join("real-owner"), owner).unwrap();
        assert!(inspect(&db, Limits::default()).is_err());
    }
}
#[test]
fn two_wal_interrupted_flush_cut_restores_and_finishes() {
    let root = root("frozen");
    let db = root.join("db");
    {
        let mut engine = Engine::open(&db, options()).unwrap();
        engine.put(b"key", b"old").unwrap();
        engine.delete(b"gone").unwrap();
        while engine.flush_step().unwrap() != Stage::Frozen {}
    }
    let copy = root.join("backup");
    let report = backup(&db, &copy, Limits::default()).unwrap();
    assert_eq!(
        report
            .files
            .iter()
            .filter(|f| f.name.ends_with(".wal"))
            .count(),
        2
    );
    let destination = root.join("restored");
    restore(&copy, &destination, Limits::default()).unwrap();
    {
        let mut engine = Engine::open(&destination, options()).unwrap();
        assert_eq!(engine.get(b"key").unwrap(), Some(b"old".to_vec()));
        engine.flush().unwrap();
        engine.put(b"key", b"new").unwrap();
    }
    assert_eq!(
        Engine::open(&destination, options())
            .unwrap()
            .get(b"key")
            .unwrap(),
        Some(b"new".to_vec())
    );
}
// Invoked in a separate process by the kill test; no destructor is run on kill.
#[test]
fn crash_child() {
    let Ok(source) = std::env::var("STRATUM_ADMIN_CHILD_SOURCE") else {
        return;
    };
    let destination = std::env::var("STRATUM_ADMIN_CHILD_DEST").unwrap();
    let point: usize = std::env::var("STRATUM_ADMIN_CHILD_POINT")
        .unwrap()
        .parse()
        .unwrap();
    let mode = std::env::var("STRATUM_ADMIN_CHILD_MODE").unwrap();
    let mut at = 0;
    let observe = |_: Boundary| {
        if at == point {
            println!("ADMIN_PAUSED");
            std::io::stdout().flush().unwrap();
            loop {
                std::thread::park();
            }
        }
        at += 1;
        Ok(())
    };
    if mode == "backup" {
        stratum_admin::backup_observed(source, destination, Limits::default(), observe).unwrap();
    } else {
        stratum_admin::restore_observed(source, destination, Limits::default(), observe).unwrap();
    }
}
#[test]
fn process_kill_every_copy_boundary_preserves_originals_and_safe_retries() {
    let root = root("kill");
    let db = root.join("db");
    let (oracle, sequence) = fixture(&db);
    let before = tree(&db);
    let good = root.join("good-backup");
    let report = backup(&db, &good, Limits::default()).unwrap();
    let backup_before = tree(&good);
    // DestinationLocked, one FileSynced per non-OWNER file, Validated, Published.
    let catalog_chunks = report
        .files
        .iter()
        .find(|f| f.name == "CATALOG")
        .unwrap()
        .bytes
        .div_ceil(64 * 1024) as usize;
    let points = report.files.len() + 2 + catalog_chunks;
    for mode in ["backup", "restore"] {
        for point in 0..points {
            let source = if mode == "backup" { &db } else { &good };
            let partial = root.join(format!("{mode}-{point}"));
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "crash_child", "--nocapture"])
                .env("STRATUM_ADMIN_CHILD_SOURCE", source)
                .env("STRATUM_ADMIN_CHILD_DEST", &partial)
                .env("STRATUM_ADMIN_CHILD_POINT", point.to_string())
                .env("STRATUM_ADMIN_CHILD_MODE", mode)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut reader = BufReader::new(child.stdout.take().unwrap());
            loop {
                let mut line = String::new();
                assert!(
                    reader.read_line(&mut line).unwrap() > 0,
                    "child exited before boundary {mode} {point}"
                );
                if line.contains("ADMIN_PAUSED") {
                    break;
                }
            }
            child.kill().unwrap();
            child.wait().unwrap();
            assert_eq!(tree(&db), before);
            assert_eq!(tree(&good), backup_before);
            if mode == "backup" {
                if point == points - 1 {
                    restore(
                        &partial,
                        root.join(format!("accepted-{point}")),
                        Limits::default(),
                    )
                    .unwrap();
                } else {
                    assert!(
                        restore(
                            &partial,
                            root.join(format!("rejected-{point}")),
                            Limits::default()
                        )
                        .is_err()
                    );
                }
                assert!(backup(&db, &partial, Limits::default()).is_err());
            } else {
                assert!(restore(&good, &partial, Limits::default()).is_err());
                if partial.join("CATALOG").exists() {
                    assert_oracle(&partial, &oracle, sequence);
                } else {
                    for _ in 0..2 {
                        assert!(Engine::open(&partial, options()).is_err());
                    }
                }
            }
            let retry = root.join(format!("retry-{mode}-{point}"));
            restore(&good, &retry, Limits::default()).unwrap();
            assert_oracle(&retry, &oracle, sequence);
        }
    }
}

#[test]
fn empty_keys_values_deletions_and_large_copy_buffers() {
    let root = root("empty-large");
    let db = root.join("db");
    let large = vec![0xa5; 180_000];
    {
        let mut e = Engine::open(&db, options()).unwrap();
        e.put(b"", b"").unwrap();
        e.put(b"large", &large).unwrap();
        e.flush().unwrap();
        e.delete(b"").unwrap();
    }
    let saved = root.join("backup");
    backup(&db, &saved, Limits::default()).unwrap();
    let restored = root.join("restored");
    restore(&saved, &restored, Limits::default()).unwrap();
    let mut e = Engine::open(&restored, options()).unwrap();
    assert_eq!(e.get(b"").unwrap(), None);
    assert_eq!(e.get(b"large").unwrap(), Some(large));
    e.put(b"", b"").unwrap();
    drop(e);
    assert_eq!(
        Engine::open(&restored, options())
            .unwrap()
            .get(b"")
            .unwrap(),
        Some(vec![])
    );
}

#[test]
fn unsupported_catalog_and_wal_versions_fail_before_destination_creation() {
    for catalog in [true, false] {
        let root = root("future");
        let db = root.join("db");
        fixture(&db);
        let report = inspect(&db, Limits::default()).unwrap();
        let file = if catalog {
            "CATALOG".to_string()
        } else {
            report
                .files
                .iter()
                .find(|f| f.name.ends_with(".wal"))
                .unwrap()
                .name
                .clone()
        };
        let mut bytes = fs::read(db.join(&file)).unwrap();
        if catalog {
            let stratum_format::Decode::Complete { record, consumed } =
                stratum_format::Codec::default().decode(&bytes)
            else {
                panic!("frame");
            };
            let mut value = record.value.unwrap().to_vec();
            value[..8].copy_from_slice(&99u64.to_le_bytes());
            let replacement = stratum_format::Codec::default()
                .encode(stratum_format::RecordRef {
                    sequence: record.sequence,
                    key: record.key,
                    value: Some(&value),
                })
                .unwrap();
            bytes.splice(..consumed, replacement);
        } else {
            // Record header stores version at byte 4. Recompute header CRC so this is a version rejection, not merely damaged CRC.
            bytes[4] = 99;
            let crc = stratum_format::crc32(&bytes[..28]);
            bytes[28..32].copy_from_slice(&crc.to_le_bytes());
        }
        fs::write(db.join(&file), bytes).unwrap();
        let before = tree(&db);
        assert!(inspect(&db, Limits::default()).is_err());
        assert!(backup(&db, root.join("copy"), Limits::default()).is_err());
        assert!(!root.join("copy").exists());
        assert_eq!(before, tree(&db));
    }
}
