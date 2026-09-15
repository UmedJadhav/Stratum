use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
};
use stratum_engine::{CompactionFault, CompactionOptions, Engine, Error, Options, Stage};
use stratum_table::{Record, Table};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn dir(label: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch/compaction");
    fs::create_dir_all(&root).unwrap();
    root.join(format!(
        "{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
fn options() -> Options {
    Options {
        flush_entries: 8,
        table: stratum_table::Options {
            target_block_bytes: 80,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn ids(e: &Engine) -> Vec<u64> {
    e.table_info().iter().map(|t| t.id).collect()
}
fn expected(mut records: Vec<Record>) -> Vec<Record> {
    records.sort_by(|a, b| a.key.cmp(&b.key).then(b.sequence.cmp(&a.sequence)));
    records.dedup_by(|a, b| a.key == b.key);
    records.retain(|r| r.value.is_some());
    records
}
fn full_state(path: &std::path::Path, e: &Engine) -> Vec<Record> {
    let mut records = Vec::new();
    for id in ids(e) {
        records.extend(
            Table::open(path.join(format!("{id:020}.sst")), options().table)
                .unwrap()
                .iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
        );
    }
    expected(records)
}
#[test]
fn arbitrary_partitions_and_selections_preserve_exact_state_get_and_two_reopens() {
    let mut seed = 0x615eed_u64;
    for case in 0..12 {
        let path = dir("partitions");
        let mut e = Engine::open(&path, options()).unwrap();
        let mut source = Vec::new();
        for n in 0..96 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let key = vec![(seed % 23) as u8];
            let value = (!seed.is_multiple_of(5)).then(|| vec![n as u8]);
            let sequence = match &value {
                Some(v) => e.put(&key, v),
                None => e.delete(&key),
            }
            .unwrap();
            source.push(Record {
                key,
                sequence,
                value,
            });
            if seed.is_multiple_of(7) {
                e.flush().unwrap();
            }
        }
        e.flush().unwrap();
        let oracle = expected(source);
        for pass in 0..8 {
            let selected: Vec<_> = ids(&e)
                .into_iter()
                .enumerate()
                .filter(|(i, _)| (i + pass + case) % 3 != 0)
                .map(|(_, id)| id)
                .collect();
            e.compact_selected(&selected).unwrap();
            assert_eq!(full_state(&path, &e), oracle, "case={case} pass={pass}");
            for key in 0..25 {
                assert_eq!(
                    e.get(&[key]).unwrap(),
                    oracle
                        .iter()
                        .find(|r| r.key == [key])
                        .and_then(|r| r.value.clone())
                );
            }
            assert!(e.table_info().iter().filter(|t| t.level == 1).count() <= 1);
            e.cleanup().unwrap();
            e.cleanup().unwrap();
        }
        drop(e);
        for _ in 0..2 {
            let mut e = Engine::open(&path, options()).unwrap();
            assert_eq!(full_state(&path, &e), oracle);
            for r in &oracle {
                assert_eq!(e.get(&r.key).unwrap(), r.value);
            }
        }
    }
}
#[test]
fn outside_older_value_never_resurrects_and_all_deleted_preserves_floor() {
    let path = dir("outside");
    let mut e = Engine::open(&path, options()).unwrap();
    e.put(b"key", b"old").unwrap();
    e.flush().unwrap();
    let old = ids(&e)[0];
    e.compact_selected(&[old]).unwrap();
    let lower = ids(&e)[0];
    assert_eq!(e.table_info()[0].level, 1);
    let seq = e.delete(b"key").unwrap();
    e.flush().unwrap();
    let tomb = *ids(&e).last().unwrap();
    e.compact_selected(&[tomb]).unwrap();
    assert!(ids(&e).contains(&lower));
    assert_eq!(e.get(b"key").unwrap(), None);
    assert_eq!(e.table_info().last().unwrap().level, 0);
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"key").unwrap(), None);
    e.compact_selected(&ids(&e)).unwrap();
    assert!(ids(&e).is_empty());
    assert!(e.compaction_stats().output_bytes >= 64);
    e.cleanup().unwrap();
    drop(e);
    for _ in 0..2 {
        let mut e = Engine::open(&path, options()).unwrap();
        assert_eq!(e.get(b"key").unwrap(), None);
        assert_eq!(e.last_sequence(), seq);
    }
    let mut e = Engine::open(&path, options()).unwrap();
    assert!(e.put(b"next", b"v").unwrap() > seq);
}
#[test]
fn empty_selection_and_active_wal_tombstone_guard_and_flush_exclusion() {
    let path = dir("empty");
    let mut e = Engine::open(&path, options()).unwrap();
    e.compact_selected(&[]).unwrap();
    assert_eq!(e.compaction_stats().attempts, 0);
    e.delete(b"gone").unwrap();
    e.flush().unwrap();
    e.put(b"active", b"v").unwrap();
    e.compact_selected(&ids(&e)).unwrap();
    assert_eq!(e.table_info()[0].records, 1);
    assert_eq!(e.get(b"gone").unwrap(), None);
    assert_eq!(e.get(b"active").unwrap(), Some(b"v".to_vec()));
    assert_eq!(e.flush_step().unwrap(), Stage::Reserved);
    assert!(matches!(e.compact_selected(&ids(&e)), Err(Error::Flushing)));
    e.flush().unwrap();
}
#[test]
fn configured_trigger_and_budgets_are_explicit() {
    let opts = Options {
        compaction: CompactionOptions {
            l0_trigger: 2,
            ..Default::default()
        },
        ..options()
    };
    let path = dir("trigger");
    let mut e = Engine::open(&path, opts).unwrap();
    for n in 0..80u8 {
        e.put(&[n % 9], &[n]).unwrap();
    }
    assert!(e.compaction_stats().installed >= 4);
    assert!(e.table_info().len() <= 3);
    for key in 0..9 {
        let latest = (0..80u8).rev().find(|n| n % 9 == key).unwrap();
        assert_eq!(e.get(&[key]).unwrap(), Some(vec![latest]));
    }
    drop(e);
    let opts = Options {
        compaction: CompactionOptions {
            max_disk_bytes: 64,
            ..Default::default()
        },
        ..options()
    };
    let mut e = Engine::open(&path, opts).unwrap();
    let live = ids(&e);
    assert!(matches!(
        e.compact_selected(&live),
        Err(Error::Limit("compaction disk overlap"))
    ));
    assert!(e.get(&[0]).is_ok());
    assert_eq!(e.compaction_stats().attempts, 0);
}
fn fixture(path: &std::path::Path) -> Engine {
    let mut e = Engine::open(path, options()).unwrap();
    for round in 0..3u8 {
        for key in 0..8u8 {
            if round == 2 && key == 0 {
                e.delete(&[key]).unwrap();
            } else {
                e.put(&[key], &[round; 50]).unwrap();
            }
        }
        e.flush().unwrap();
    }
    e
}
fn check_fixture(e: &mut Engine) {
    for key in 0..8 {
        assert_eq!(
            e.get(&[key]).unwrap(),
            if key == 0 { None } else { Some(vec![2; 50]) }
        );
    }
}
#[test]
fn injected_merge_write_sync_catalog_failures_retain_inputs_and_reopen_twice() {
    for fault in [
        CompactionFault::MergeAfter(3),
        CompactionFault::WriteAfter(17),
        CompactionFault::FileSync,
        CompactionFault::DirectorySync,
        CompactionFault::CatalogWrite,
        CompactionFault::CatalogSync,
    ] {
        let path = dir("fault");
        let mut e = fixture(&path);
        let live = ids(&e);
        e.inject_compaction_fault(fault);
        assert!(
            matches!(e.compact_selected(&live), Err(Error::Indeterminate(_))),
            "{fault:?}"
        );
        assert!(matches!(e.get(&[1]), Err(Error::Poisoned)));
        println!(
            "fault={fault:?} retained_inputs={} stats={:?}",
            live.len(),
            e.compaction_stats()
        );
        assert!(e.compaction_stats().output_bytes > 0, "{fault:?}");
        if fault == CompactionFault::WriteAfter(17) {
            assert_eq!(e.compaction_stats().output_bytes, 17);
        }
        for id in &live {
            assert!(path.join(format!("{id:020}.sst")).exists());
        }
        drop(e);
        for _ in 0..2 {
            let mut e = Engine::open(&path, options()).unwrap();
            check_fixture(&mut e);
            e.cleanup().unwrap();
            e.cleanup().unwrap();
        }
    }
}
#[test]
fn actual_post_open_input_read_failure_is_not_successful_truncation() {
    let path = dir("read-failure");
    let mut e = fixture(&path);
    let live = ids(&e);
    let input = path.join(format!("{:020}.sst", live[0]));
    let original = fs::read(&input).unwrap();
    // Fault fixture violates the private immutable-file contract only to exercise
    // actual TableIter I/O: truncate after validated open, then restore to recover.
    fs::OpenOptions::new()
        .write(true)
        .open(&input)
        .unwrap()
        .set_len(364)
        .unwrap();
    assert!(e.compact_selected(&live).is_err());
    assert_eq!(e.compaction_stats().installed, 0);
    assert!(e.compaction_stats().input_read_bytes > 0);
    assert!(e.compaction_stats().output_bytes > 0);
    for id in &live {
        assert!(path.join(format!("{id:020}.sst")).exists());
    }
    drop(e);
    fs::write(&input, original).unwrap();
    for _ in 0..2 {
        check_fixture(&mut Engine::open(&path, options()).unwrap());
    }
}
#[test]
fn subprocess_kills_all_compaction_boundaries_external_ledger_two_reopens() {
    for mode in ["mixed", "empty"] {
        for stage in [
            "BeforeReserve",
            "Reserved",
            "BeforeCreate",
            "Created",
            "Merged",
            "BeforeFileSync",
            "FileSynced",
            "BeforeLink",
            "Linked",
            "BeforeUnlink",
            "Named",
            "BeforeDirectorySync",
            "DirectorySynced",
            "BeforeCatalog",
            "CatalogCommitted",
            "BeforePublish",
            "Published",
            "BeforeCleanup",
            "Cleaned",
        ] {
            let path = dir(stage);
            let ledger_path = path.with_extension("acks");
            let mut ledger = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&ledger_path)
                .unwrap();
            let mut child = Command::new(env!("CARGO_BIN_EXE_compaction-crash"))
                .arg(&path)
                .arg(stage)
                .arg(mode)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut reader = BufReader::new(child.stdout.take().unwrap());
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0, "{stage}");
                if line.starts_with("ACK") {
                    ledger.write_all(line.as_bytes()).unwrap();
                    ledger.sync_all().unwrap();
                }
                if line.starts_with("PAUSE") {
                    break;
                }
            }
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            let mut expected = BTreeMap::new();
            let mut floor = 0;
            for line in fs::read_to_string(&ledger_path).unwrap().lines() {
                let fields: Vec<_> = line.split_whitespace().collect();
                let key = fields[1].parse::<u8>().unwrap();
                floor = floor.max(fields[3].parse::<u64>().unwrap());
                if fields[2] == "delete" {
                    expected.remove(&key);
                } else {
                    expected.insert(key, fields[2].parse::<u8>().unwrap());
                }
            }
            for _ in 0..2 {
                let mut e = Engine::open(&path, options()).unwrap();
                for key in 0..8 {
                    assert_eq!(
                        e.get(&[key]).unwrap(),
                        expected.get(&key).map(|v| vec![*v]),
                        "{stage}"
                    );
                }
                assert_eq!(e.last_sequence(), floor);
                e.cleanup().unwrap();
            }
            let mut e = Engine::open(&path, options()).unwrap();
            assert!(e.put(b"continued", b"yes").unwrap() > floor);
        }
    }
}

#[test]
fn v1_arbitrary_sequence_order_and_older_wal_survive_catalog_upgrade() {
    use stratum_format::{Codec, RecordRef};
    let path = dir("v1-upgrade");
    fs::create_dir(&path).unwrap();
    let nums = [1u64, 6, 0, 1, 4, 5, 1, 2, 3, 4];
    let body: Vec<_> = nums.iter().flat_map(|n| n.to_le_bytes()).collect();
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
        path.join("00000000000000000005.wal"),
        Codec::default()
            .encode(RecordRef {
                sequence: 1,
                key: b"x",
                value: Some(b"old-wal"),
            })
            .unwrap(),
    )
    .unwrap();
    for (i, sequence) in [50, 3, 70, 8].into_iter().enumerate() {
        stratum_table::write_table(
            path.join(format!("{:020}.sst", i + 1)),
            [RecordRef {
                sequence,
                key: b"x",
                value: if sequence == 70 {
                    None
                } else {
                    Some(b"old-table")
                },
            }],
            options().table,
        )
        .unwrap();
    }
    let preserved = fs::read(path.join("00000000000000000001.sst")).unwrap();
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"x").unwrap(), None);
    assert_eq!(e.last_sequence(), 70);
    e.compact_selected(&[3, 4]).unwrap();
    assert_eq!(e.get(b"x").unwrap(), None);
    assert_eq!(
        fs::read(path.join("00000000000000000001.sst")).unwrap(),
        preserved
    );
    e.compact_selected(&ids(&e)).unwrap();
    assert_eq!(
        e.table_info()[0].records,
        1,
        "old WAL requires retaining tombstone"
    );
    e.cleanup().unwrap();
    drop(e);
    for _ in 0..2 {
        let mut e = Engine::open(&path, options()).unwrap();
        assert_eq!(e.get(b"x").unwrap(), None);
        assert_eq!(e.last_sequence(), 70);
    }
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.put(b"continued", b"v").unwrap(), 71);
    e.flush().unwrap();
    drop(e);
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.get(b"x").unwrap(), None);
    assert_eq!(e.get(b"continued").unwrap(), Some(b"v".to_vec()));
}
#[test]
fn invalid_selection_and_input_ceiling_do_not_poison_or_reserve() {
    let path = dir("selection");
    let mut e = fixture(&path);
    let live = ids(&e);
    let catalog = fs::read(path.join("CATALOG")).unwrap();
    for selected in [vec![live[0], live[0]], vec![u64::MAX]] {
        assert!(e.compact_selected(&selected).is_err());
        check_fixture(&mut e);
    }
    assert_eq!(fs::read(path.join("CATALOG")).unwrap(), catalog);
    drop(e);
    let mut e = Engine::open(
        &path,
        Options {
            compaction: CompactionOptions {
                max_inputs: 1,
                ..Default::default()
            },
            ..options()
        },
    )
    .unwrap();
    assert!(matches!(
        e.compact_selected(&live),
        Err(Error::Limit("compaction inputs"))
    ));
    check_fixture(&mut e);
}

#[test]
fn imported_empty_output_preserves_scanned_floor_not_just_old_catalog_floor() {
    use stratum_format::{Codec, RecordRef};
    let path = dir("imported-floor");
    fs::create_dir(&path).unwrap();
    let body: Vec<_> = [1u64, 3, 0, 1, 1, 2, 1]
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
    fs::write(path.join("00000000000000000002.wal"), []).unwrap();
    stratum_table::write_table(
        path.join("00000000000000000001.sst"),
        [RecordRef {
            sequence: 70,
            key: b"deleted",
            value: None,
        }],
        options().table,
    )
    .unwrap();
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.last_sequence(), 70);
    e.compact_selected(&[1]).unwrap();
    assert!(e.table_info().is_empty());
    e.cleanup().unwrap();
    drop(e);
    for _ in 0..2 {
        let mut e = Engine::open(&path, options()).unwrap();
        assert_eq!(e.get(b"deleted").unwrap(), None);
        assert_eq!(e.last_sequence(), 70);
    }
    let mut e = Engine::open(&path, options()).unwrap();
    assert_eq!(e.put(b"new", b"v").unwrap(), 71);
}
