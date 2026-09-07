use std::{fs, path::PathBuf};
use stratum_format::crc32;
use stratum_table::{
    Error, FilterMode, Options, Record, Table, write_table, write_table_with_filter,
};
static NEXT_PATH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
fn path() -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scratch")
        .join(format!(
            "bloom-{}-{}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
    fs::create_dir_all(&dir).unwrap();
    dir.join("table.sst")
}
fn records() -> Vec<Record> {
    (0u64..1000)
        .map(|i| Record {
            sequence: i + 1,
            key: (i * 2).to_be_bytes().to_vec(),
            value: if i % 3 == 0 { None } else { Some(vec![]) },
        })
        .collect()
}
#[test]
fn same_sst_modes_match_set_and_save_reads() {
    let records = records();
    let path = path();
    write_table_with_filter(
        &path,
        records.iter().map(Record::as_ref),
        Options::default(),
        records.len() as u64,
    )
    .unwrap();
    let mut table = Table::open(&path, Options::default()).unwrap();
    assert!(table.has_filter());
    for i in 0u64..2001 {
        let key = i.to_be_bytes();
        let oracle = records.iter().find(|r| r.key == key).cloned();
        for mode in [FilterMode::Enabled, FilterMode::Disabled] {
            assert_eq!(table.get_with_filter(&key, mode).unwrap(), oracle);
        }
    }
    assert_eq!(
        table.iter().collect::<Result<Vec<_>, _>>().unwrap(),
        records
    );
    let mut work = Vec::new();
    for mode in [FilterMode::Disabled, FilterMode::Enabled] {
        table.reset_read_work();
        for i in (1u64..1999).step_by(2) {
            assert!(
                table
                    .get_with_filter(&i.to_be_bytes(), mode)
                    .unwrap()
                    .is_none()
            );
        }
        work.push(table.read_work());
    }
    assert!(work[0].blocks > 900);
    assert!(work[1].blocks < work[0].blocks / 10);
}
#[test]
fn v1_fallback_v2_missing_optional_empty_and_count_policy() {
    for filtered in [false, true] {
        let path = path();
        if filtered {
            write_table_with_filter(&path, [], Options::default(), 0).unwrap();
        } else {
            write_table(&path, [], Options::default()).unwrap();
        }
        let mut table = Table::open(&path, Options::default()).unwrap();
        assert_eq!(table.has_filter(), filtered);
        assert!(table.get(b"a").unwrap().is_none());
    }
    let p = path();
    write_table(&p, [], Options::default()).unwrap();
    let mut bytes = fs::read(&p).unwrap();
    bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
    let crc = crc32(&bytes[..60]);
    bytes[60..].copy_from_slice(&crc.to_le_bytes());
    fs::write(&p, bytes).unwrap();
    assert!(!Table::open(&p, Options::default()).unwrap().has_filter());
    let r = records();
    for count in [999, 1001] {
        let p = path();
        assert!(matches!(
            write_table_with_filter(&p, r.iter().map(Record::as_ref), Options::default(), count),
            Err(Error::Boundary)
        ));
        assert!(!p.exists());
    }
    let p = path();
    assert!(matches!(
        write_table_with_filter(&p, [r[0].as_ref(), r[0].as_ref()], Options::default(), 2),
        Err(Error::Order)
    ));
    assert!(!p.exists());
    let p = path();
    let options = Options {
        max_file_bytes: 64,
        ..Options::default()
    };
    assert!(write_table_with_filter(&p, [], options, 0).is_err());
    assert!(!p.exists());
}
#[test]
fn corruption_and_repaired_crc_false_negative_are_rejected() {
    let r = records();
    let p = path();
    write_table_with_filter(&p, r.iter().map(Record::as_ref), Options::default(), 1000).unwrap();
    let original = fs::read(&p).unwrap();
    let f = original.len() - 64;
    let len = u32::from_le_bytes(original[f + 12..f + 16].try_into().unwrap()) as usize;
    let start = f - len;
    let mut bad = original.clone();
    bad[start + 52] ^= 1;
    fs::write(&p, &bad).unwrap();
    assert!(matches!(
        Table::open(&p, Options::default()),
        Err(Error::Filter(stratum_bloom::Error::Checksum))
    ));
    bad = original.clone();
    bad[start + 52..f - 4].fill(0);
    let crc = crc32(&bad[start..f - 4]);
    bad[f - 4..f].copy_from_slice(&crc.to_le_bytes());
    fs::write(&p, &bad).unwrap();
    assert!(matches!(
        Table::open(&p, Options::default()),
        Err(Error::FilterMismatch)
    ));
    for length in [1, u32::MAX, 88] {
        bad = original.clone();
        bad[f + 12..f + 16].copy_from_slice(&length.to_le_bytes());
        let crc = crc32(&bad[f..f + 60]);
        bad[f + 60..].copy_from_slice(&crc.to_le_bytes());
        fs::write(&p, &bad).unwrap();
        assert!(Table::open(&p, Options::default()).is_err());
    }
}

#[test]
fn filter_budget_checked_before_filter_allocation() {
    let p = path();
    write_table_with_filter(&p, [], Options::default(), 0).unwrap();
    assert!(matches!(
        Table::open_with_filter_budget(&p, Options::default(), 87),
        Err(Error::Limit("filter bytes"))
    ));
    let table = Table::open_with_filter_budget(&p, Options::default(), 88).unwrap();
    assert_eq!(table.filter_bytes(), 88);
    assert!(matches!(
        Table::open_with_filter_budget(&p, Options::default(), usize::MAX),
        Err(Error::InvalidOptions)
    ));
    let p = path();
    write_table(&p, [], Options::default()).unwrap();
    assert_eq!(
        Table::open_with_filter_budget(&p, Options::default(), 0)
            .unwrap()
            .filter_bytes(),
        0
    );
}
