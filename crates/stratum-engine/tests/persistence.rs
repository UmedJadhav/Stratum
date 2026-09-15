use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use stratum_engine::{Engine, Error, Fault, Options, Stage};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn dir(label: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch/persistence");
    fs::create_dir_all(&root).unwrap();
    root.join(format!(
        "{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
fn options() -> Options {
    Options {
        flush_entries: 3,
        ..Options::default()
    }
}
fn finish(engine: &mut Engine) {
    if engine.stage() == Stage::Frozen {
        engine.flush().unwrap();
    }
}
#[test]
fn twenty_cycles_match_independent_map_and_transition_reads() {
    let path = dir("oracle");
    let mut engine = Engine::open(&path, options()).unwrap();
    let mut oracle = BTreeMap::new();
    let mut last = 0;
    for cycle in 0..20u8 {
        for n in 0..3u8 {
            let key = (cycle + n) % 11;
            last = if (cycle + n) % 4 == 0 {
                oracle.remove(&key);
                engine.delete(&[key]).unwrap()
            } else {
                oracle.insert(key, cycle);
                engine.put(&[key], &[cycle]).unwrap()
            };
        }
        loop {
            let stage = engine.flush_step().unwrap();
            for key in 0..12 {
                assert_eq!(
                    engine.get(&[key]).unwrap(),
                    oracle.get(&key).map(|&v| vec![v])
                );
            }
            if stage == Stage::Retired {
                break;
            }
        }
    }
    drop(engine);
    for _ in 0..2 {
        let mut e = Engine::open(&path, options()).unwrap();
        for key in 0..12 {
            assert_eq!(e.get(&[key]).unwrap(), oracle.get(&key).map(|&v| vec![v]));
        }
        assert!(e.put(b"continued", b"yes").unwrap() > last);
        last = e.last_sequence();
    }
}
#[test]
fn actual_kill_every_install_and_initialization_boundary_with_external_ack_ledger() {
    let stages = [
        "owner-locked",
        "catalog-created",
        "catalog-file-synced",
        "catalog-directory-synced",
        "initial-reserved",
        "initial-wal-created",
        "initial-wal-file-synced",
        "initial-wal-synced",
        "initial-committed",
        "owner-initialized",
        "Reserved",
        "WalSynced",
        "RotationCommitted",
        "Frozen",
        "TableReserved",
        "TableSynced",
        "TableLinked",
        "TableNamed",
        "DirectorySynced",
        "CatalogCommitted",
        "Published",
        "Retired",
    ];
    for stage in stages {
        let path = dir(stage);
        let ledger_path = path.with_extension("acks");
        let mut ledger = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&ledger_path)
            .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_engine-crash"))
            .arg(&path)
            .arg(stage)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut acknowledged = Vec::new();
        loop {
            let mut line = String::new();
            assert!(
                reader.read_line(&mut line).unwrap() > 0,
                "child ended before {stage}"
            );
            if line.starts_with("ACK") {
                ledger.write_all(line.as_bytes()).unwrap();
                ledger.sync_all().unwrap();
                let fields: Vec<_> = line.split_whitespace().collect();
                acknowledged.push((
                    fields[1].parse::<u8>().unwrap(),
                    fields[2].parse::<u8>().unwrap(),
                ));
            }
            if line.starts_with("PAUSE") {
                break;
            }
        }
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        let persisted: Vec<(u8, u8)> = fs::read_to_string(&ledger_path)
            .unwrap()
            .lines()
            .map(|line| {
                let fields: Vec<_> = line.split_whitespace().collect();
                (fields[1].parse().unwrap(), fields[2].parse().unwrap())
            })
            .collect();
        assert_eq!(persisted, acknowledged);
        let acknowledged = persisted;

        for recovery in 0..2 {
            let mut engine = Engine::open(&path, options()).unwrap();
            for &(k, v) in &acknowledged {
                assert_eq!(
                    engine.get(&[k]).unwrap(),
                    Some(vec![v]),
                    "{stage}, recovery {recovery}"
                );
            }
            finish(&mut engine);
            engine.put(b"after", &[recovery]).unwrap();
        }
        let mut e = Engine::open(&path, options()).unwrap();
        assert_eq!(e.get(b"after").unwrap(), Some(vec![1]));
    }
}
#[test]
fn catalog_write_and_sync_failure_poison_then_recover_twice() {
    for fault in [Fault::CatalogWrite, Fault::CatalogSync] {
        for target in [
            Stage::Idle,
            Stage::WalSynced,
            Stage::Frozen,
            Stage::DirectorySynced,
        ] {
            let path = dir("fault");
            let mut e = Engine::open(&path, options()).unwrap();
            e.put(b"ack", b"durable").unwrap();
            while e.stage() != target {
                e.flush_step().unwrap();
            }
            e.inject_fault(fault);
            assert!(matches!(e.flush_step(), Err(Error::Indeterminate(_))));
            assert!(matches!(e.get(b"ack"), Err(Error::Poisoned)));
            assert!(matches!(e.put(b"bad", b"x"), Err(Error::Poisoned)));
            drop(e);
            for _ in 0..2 {
                let mut e = Engine::open(&path, options()).unwrap();
                assert_eq!(e.get(b"ack").unwrap(), Some(b"durable".to_vec()));
                finish(&mut e);
                e.put(b"continued", b"ok").unwrap();
            }
        }
    }
}
#[test]
fn lock_survives_all_rotation_boundaries() {
    let path = dir("lock");
    let mut e = Engine::open(&path, options()).unwrap();
    e.put(b"a", b"b").unwrap();
    loop {
        assert!(matches!(Engine::open(&path, options()), Err(Error::Locked)));
        if e.flush_step().unwrap() == Stage::Retired {
            break;
        }
    }
}
#[test]
fn incomplete_orphans_never_adopted_and_ids_never_reused_after_cleanup() {
    let path = dir("orphan");
    let mut e = Engine::open(&path, options()).unwrap();
    e.put(b"a", b"b").unwrap();
    drop(e);
    fs::write(path.join("00000000000000005000.tmp"), b"partial").unwrap();
    fs::write(path.join("00000000000000005001.sst"), b"invalid orphan").unwrap();
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.orphans().unwrap().len(), 2);
    e.cleanup().unwrap();
    e.cleanup().unwrap();
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    e.flush().unwrap();
    assert!(fs::read_dir(&path).unwrap().any(|f| {
        f.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("00000000000000005003")
    }));
    assert_eq!(e.get(b"a").unwrap(), Some(b"b".to_vec()));
}
#[test]
fn missing_or_corrupt_referenced_files_are_fatal() {
    for corrupt in [false, true] {
        let path = dir("missing");
        let mut e = Engine::open(&path, options()).unwrap();
        e.put(b"a", b"b").unwrap();
        e.flush().unwrap();
        drop(e);
        let sst = fs::read_dir(&path)
            .unwrap()
            .map(|f| f.unwrap().path())
            .find(|p| p.extension().is_some_and(|e| e == "sst"))
            .unwrap();
        if corrupt {
            fs::write(sst, b"broken").unwrap();
        } else {
            fs::remove_file(sst).unwrap();
        }
        assert!(Engine::open(&path, options()).is_err());
    }
}
#[test]
fn complete_bad_catalog_is_fatal_but_torn_suffix_allowed() {
    for bad in [false, true] {
        let path = dir("catalog");
        let mut e = Engine::open(&path, options()).unwrap();
        e.put(b"a", b"b").unwrap();
        drop(e);
        let mut f = OpenOptions::new()
            .append(true)
            .open(path.join("CATALOG"))
            .unwrap();
        f.write_all(&vec![0; if bad { 32 } else { 17 }]).unwrap();
        f.sync_all().unwrap();
        let reopened = Engine::open(&path, options());
        if bad {
            assert!(reopened.is_err());
        } else {
            assert_eq!(reopened.unwrap().get(b"a").unwrap(), Some(b"b".to_vec()));
        }
    }
}
#[test]
fn unknown_directory_and_missing_catalog_are_not_initialization() {
    let path = dir("unknown");
    fs::create_dir(&path).unwrap();
    fs::write(path.join("user-file"), b"keep").unwrap();
    assert!(Engine::open(&path, options()).is_err());
    assert_eq!(fs::read(path.join("user-file")).unwrap(), b"keep");
    let path = dir("deleted-catalog");
    drop(Engine::open(&path, options()).unwrap());
    fs::remove_file(path.join("CATALOG")).unwrap();
    assert!(Engine::open(&path, options()).is_err());
}

#[test]
fn referenced_wal_is_never_recreated_and_newer_floor_does_not_drop_old_keys() {
    let path = dir("wal-missing");
    let mut e = Engine::open(&path, options()).unwrap();
    e.put(b"old", b"valid").unwrap();
    while e.flush_step().unwrap() != Stage::Frozen {}
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"old").unwrap(), Some(b"valid".to_vec()));
    e.flush().unwrap();
    let seq = e.put(b"new", b"value").unwrap();
    assert!(seq > 1);
    drop(e);
    let wal = fs::read_dir(&path)
        .unwrap()
        .map(|f| f.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "wal"))
        .unwrap();
    fs::remove_file(&wal).unwrap();
    assert!(Engine::open(&path, options()).is_err());
    assert!(!wal.exists());
}

#[test]
fn table_name_collision_never_overwrites_existing_bytes() {
    let path = dir("collision");
    let mut e = Engine::open(&path, options()).unwrap();
    e.put(b"k", b"v").unwrap();
    while e.flush_step().unwrap() != Stage::TableSynced {}
    let temp = fs::read_dir(&path)
        .unwrap()
        .map(|f| f.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "tmp"))
        .unwrap();
    let final_path = temp.with_extension("sst");
    fs::write(&final_path, b"do not overwrite").unwrap();
    assert!(e.flush_step().is_err());
    assert_eq!(fs::read(final_path).unwrap(), b"do not overwrite");
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"k").unwrap(), Some(b"v".to_vec()));
    e.flush().unwrap();
}

#[test]
fn aggregate_index_budget_is_enforced_without_losing_acknowledged_data() {
    let path = dir("index-bound");
    let opts = Options {
        max_total_index_bytes: 26,
        ..options()
    };
    let mut e = Engine::open(&path, opts).unwrap();
    e.put(b"a", b"1").unwrap();
    e.flush().unwrap();
    e.put(b"b", b"2").unwrap();
    assert!(e.flush().is_err());
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"a").unwrap(), Some(b"1".to_vec()));
    assert_eq!(e.get(b"b").unwrap(), Some(b"2".to_vec()));
    e.flush().unwrap();
}

#[test]
fn replay_below_sst_max_keeps_old_valid_key_then_assigns_global_floor() {
    use stratum_format::{Codec, RecordRef};
    let path = dir("floor");
    fs::create_dir(&path).unwrap();
    let values = [1u64, 3, 100, 1, 1, 1, 2];
    let body: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    fs::write(
        path.join("CATALOG"),
        Codec::default()
            .encode(RecordRef {
                sequence: 1,
                key: b"catalog",
                value: Some(&body),
            })
            .unwrap(),
    )
    .unwrap();
    fs::write(
        path.join("00000000000000000001.wal"),
        Codec::default()
            .encode(RecordRef {
                sequence: 3,
                key: b"old-valid",
                value: Some(b"still here"),
            })
            .unwrap(),
    )
    .unwrap();
    stratum_table::write_table(
        path.join("00000000000000000002.sst"),
        [RecordRef {
            sequence: 100,
            key: b"different-key",
            value: Some(b"newer"),
        }],
        Default::default(),
    )
    .unwrap();
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"old-valid").unwrap(), Some(b"still here".to_vec()));
    assert_eq!(e.put(b"next", b"v").unwrap(), 101);
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"old-valid").unwrap(), Some(b"still here".to_vec()));
}

#[test]
fn hot_key_updates_also_force_bounded_wal_generations() {
    let path = dir("hot-key");
    let mut e = Engine::open(&path, options()).unwrap();
    for i in 0..40u8 {
        e.put(b"same", &[i]).unwrap();
    }
    e.flush().unwrap();
    assert!(
        fs::read_dir(&path)
            .unwrap()
            .filter(|e| e
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "sst"))
            .count()
            >= 10
    );
    drop(e);
    assert_eq!(
        Engine::open(&path, options())
            .unwrap()
            .get(b"same")
            .unwrap(),
        Some(vec![39])
    );
}

#[test]
fn initialized_owner_rejects_lost_complete_catalog_prefix() {
    let path = dir("lost-authority");
    let mut e = Engine::open(&path, options()).unwrap();
    e.put(b"ack", b"v").unwrap();
    drop(e);
    fs::write(path.join("CATALOG"), b"").unwrap();
    assert!(matches!(
        Engine::open(&path, options()),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn validated_partial_catalog_body_is_torn_but_complete_bad_crc_is_fatal() {
    for complete in [false, true] {
        let path = dir("catalog-body");
        let mut e = Engine::open(&path, options()).unwrap();
        e.put(b"ack", b"v").unwrap();
        let before = fs::metadata(path.join("CATALOG")).unwrap().len() as usize;
        assert_eq!(e.flush_step().unwrap(), Stage::Reserved);
        drop(e);
        let mut bytes = fs::read(path.join("CATALOG")).unwrap();
        if complete {
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
        } else {
            bytes.truncate(before + 35);
        }
        fs::write(path.join("CATALOG"), bytes).unwrap();
        if complete {
            assert!(Engine::open(&path, options()).is_err());
        } else {
            for _ in 0..2 {
                let mut e = Engine::open(&path, options()).unwrap();
                assert_eq!(e.get(b"ack").unwrap(), Some(b"v".to_vec()));
                e.put(b"more", b"x").unwrap();
            }
        }
    }
}

#[test]
fn cleanup_failure_poison_and_retry_preserve_high_water_mark() {
    let path = dir("cleanup-retry");
    drop(Engine::open(&path, options()).unwrap());
    let orphan = path.join("00000000000000009000.tmp");
    fs::create_dir(&orphan).unwrap();
    let mut e = Engine::open(&path, options()).unwrap();
    assert!(matches!(e.cleanup(), Err(Error::Indeterminate(_))));
    assert!(matches!(e.get(b"k"), Err(Error::Poisoned)));
    drop(e);
    fs::remove_dir(orphan).unwrap();
    let mut e = Engine::open(&path, options()).unwrap();
    e.cleanup().unwrap();
    e.put(b"k", b"v").unwrap();
    e.flush().unwrap();
    assert!(fs::read_dir(&path).unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("00000000000000009002")
    }));
}

#[test]
fn v2_aggregate_filter_budget_exact_under_zero_and_publication() {
    use stratum_format::{Codec, RecordRef};
    let path = dir("v2-filter-budget");
    fs::create_dir(&path).unwrap();
    let body: Vec<u8> = [1u64, 4, 2, 1, 2, 1, 2, 3]
        .iter()
        .flat_map(|n| n.to_le_bytes())
        .collect();
    fs::write(
        path.join("CATALOG"),
        Codec::default()
            .encode(RecordRef {
                sequence: 1,
                key: b"catalog",
                value: Some(&body),
            })
            .unwrap(),
    )
    .unwrap();
    fs::write(path.join("00000000000000000001.wal"), b"").unwrap();
    let mut total = 0;
    for (id, key) in [(2, b"a"), (3, b"b")] {
        let file = path.join(format!("{id:020}.sst"));
        stratum_table::write_table_with_filter(
            &file,
            [RecordRef {
                sequence: id - 1,
                key,
                value: Some(b"v"),
            }],
            Default::default(),
            1,
        )
        .unwrap();
        total += stratum_table::Table::open(&file, Default::default())
            .unwrap()
            .filter_bytes();
    }
    assert!(total > 0);
    for budget in [0, total - 1] {
        assert!(
            Engine::open(
                &path,
                Options {
                    max_total_filter_bytes: budget,
                    ..options()
                }
            )
            .is_err()
        );
    }
    let opts = Options {
        max_total_filter_bytes: total,
        ..options()
    };
    let mut e = Engine::open(&path, opts).unwrap();
    assert_eq!(e.get(b"a").unwrap(), Some(b"v".to_vec()));
    assert_eq!(e.get(b"b").unwrap(), Some(b"v".to_vec()));
    assert_eq!(e.put(b"c", b"v").unwrap(), 3);
    e.flush().unwrap();
    drop(e);
    let mut e = Engine::open(&path, opts).unwrap();
    assert_eq!(e.get(b"c").unwrap(), Some(b"v".to_vec()));
}
