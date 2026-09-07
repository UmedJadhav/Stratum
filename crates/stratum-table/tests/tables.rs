use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
use stratum_format::{MAX_KEY_BYTES, MAX_VALUE_BYTES, crc32};
use stratum_table::{Error, FOOTER_BYTES, Options, Record, Table, write_table};
static ID: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&root).unwrap();
        loop {
            let p = root.join(format!(
                "table-test-{}-{}",
                std::process::id(),
                ID.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&p) {
                Ok(()) => return Self(p),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => panic!("{e}"),
            }
        }
    }
    fn file(&self) -> PathBuf {
        self.0.join("table.sst")
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn record(key: &[u8], value: Option<&[u8]>, sequence: u64) -> Record {
    Record {
        key: key.to_vec(),
        value: value.map(<[u8]>::to_vec),
        sequence,
    }
}
fn tiny() -> Options {
    Options {
        target_block_bytes: 80,
        ..Options::default()
    }
}
fn write(path: &Path, rows: &[Record], options: Options) {
    write_table(path, rows.iter().map(Record::as_ref), options).unwrap();
}
fn repair_footer(bytes: &mut [u8]) {
    let n = bytes.len();
    let crc = crc32(&bytes[n - 64..n - 4]);
    bytes[n - 4..].copy_from_slice(&crc.to_le_bytes());
}
fn index_start(bytes: &[u8]) -> usize {
    u64::from_le_bytes(
        bytes[bytes.len() - 48..bytes.len() - 40]
            .try_into()
            .unwrap(),
    ) as usize
}
fn repair_index(bytes: &mut [u8]) {
    let n = bytes.len();
    let crc = crc32(&bytes[index_start(bytes)..n - 64]);
    bytes[n - 8..n - 4].copy_from_slice(&crc.to_le_bytes());
    repair_footer(bytes);
}
fn reject(bytes: &[u8]) -> Error {
    let dir = Scratch::new();
    fs::write(dir.file(), bytes).unwrap();
    Table::open(dir.file(), Options::default()).unwrap_err()
}

#[test]
fn source_map_oracle_all_boundaries_prefixes_and_binary_keys() {
    let dir = Scratch::new();
    let mut source = BTreeMap::new();
    for (n, key) in [
        b"".as_slice(),
        b"a",
        b"aa",
        b"ab",
        b"b",
        b"b\0",
        b"b\0\xff",
        b"\xff",
    ]
    .into_iter()
    .enumerate()
    {
        let row = record(
            key,
            if n % 3 == 0 { None } else { Some(b"") },
            u64::MAX - n as u64,
        );
        source.insert(key.to_vec(), row);
    }
    let rows: Vec<_> = source.values().cloned().collect();
    write(&dir.file(), &rows, tiny());
    let mut table = Table::open(dir.file(), tiny()).unwrap();
    assert!(table.stats().blocks >= 4);
    assert_eq!(table.iter().collect::<Result<Vec<_>, _>>().unwrap(), rows);
    for key in source.keys().map(Vec::as_slice).chain([
        b"0".as_slice(),
        b"a\0",
        b"ac",
        b"b\x01",
        b"\xff\0",
    ]) {
        assert_eq!(table.get(key).unwrap(), source.get(key).cloned());
    }
    let owned = table.get(b"a").unwrap().unwrap();
    drop(table);
    assert_eq!(owned.value, Some(vec![]));
}

#[test]
fn valid_empty_table_has_only_footer_and_fused_empty_iterator() {
    let dir = Scratch::new();
    let options = Options {
        max_index_bytes: 0,
        max_blocks: 0,
        max_file_bytes: 64,
        ..tiny()
    };
    write(&dir.file(), &[], options);
    let mut table = Table::open(dir.file(), options).unwrap();
    assert_eq!(table.stats().file_bytes, 64);
    assert_eq!(table.get(b"").unwrap(), None);
    let mut iter = table.iter();
    assert!(iter.next().is_none());
    assert!(iter.next().is_none());
}

#[test]
fn oversized_single_entry_maximum_payload_preserves_sequence_and_value() {
    let dir = Scratch::new();
    let rows = vec![
        record(b"", None, 7),
        record(
            &vec![b'a'; MAX_KEY_BYTES],
            Some(&vec![9; MAX_VALUE_BYTES]),
            u64::MAX,
        ),
        record(b"z", Some(b""), 1),
    ];
    write(&dir.file(), &rows, Options::default());
    let mut table = Table::open(dir.file(), Options::default()).unwrap();
    assert_eq!(table.stats().blocks, 3);
    for row in &rows {
        assert_eq!(table.get(&row.key).unwrap(), Some(row.clone()));
    }
    assert_eq!(table.iter().collect::<Result<Vec<_>, _>>().unwrap(), rows);
}

#[test]
fn duplicate_descending_and_invalid_records_clean_partial_files() {
    for rows in [
        vec![record(b"a", None, 1), record(b"a", Some(b""), 2)],
        vec![record(b"z", None, 1), record(b"a", None, 2)],
        vec![record(b"a", None, 0)],
        vec![record(&vec![0; MAX_KEY_BYTES + 1], None, 1)],
        vec![record(b"a", Some(&vec![0; MAX_VALUE_BYTES + 1]), 1)],
    ] {
        let dir = Scratch::new();
        assert!(write_table(dir.file(), rows.iter().map(Record::as_ref), tiny()).is_err());
        assert!(!dir.file().exists());
    }
    let dir = Scratch::new();
    let rows = [
        record(b"a", None, 1),
        record(b"b", None, 2),
        record(b"a", None, 3),
    ];
    assert!(matches!(
        write_table(
            dir.file(),
            rows.iter().map(Record::as_ref),
            Options {
                target_block_bytes: 40,
                ..tiny()
            }
        ),
        Err(Error::Order)
    ));
    assert!(!dir.file().exists());
}

#[test]
fn create_never_clobbers_existing_files_or_directories() {
    let dir = Scratch::new();
    fs::write(dir.file(), b"preserve me").unwrap();
    assert!(matches!(
        write_table(dir.file(), [], tiny()),
        Err(Error::Io(_))
    ));
    assert_eq!(fs::read(dir.file()).unwrap(), b"preserve me");
    assert!(write_table(&dir.0, [], tiny()).is_err());
    assert!(dir.0.is_dir());
}

#[test]
fn exact_budgets_and_one_byte_or_one_block_under_are_checked() {
    let dir = Scratch::new();
    let rows = [record(b"a", None, 1), record(b"b", None, 2)];
    write(&dir.file(), &rows, tiny());
    let stats = Table::open(dir.file(), tiny()).unwrap().stats();
    let exact = Options {
        max_index_bytes: stats.index_bytes,
        max_blocks: stats.blocks,
        max_file_bytes: stats.file_bytes,
        ..tiny()
    };
    Table::open(dir.file(), exact).unwrap();
    for opt in [
        Options {
            max_index_bytes: exact.max_index_bytes - 1,
            ..exact
        },
        Options {
            max_blocks: exact.max_blocks - 1,
            ..exact
        },
        Options {
            max_file_bytes: exact.max_file_bytes - 1,
            ..exact
        },
    ] {
        assert!(matches!(Table::open(dir.file(), opt), Err(Error::Limit(_))));
        let out = dir.0.join("failed");
        assert!(matches!(
            write_table(&out, rows.iter().map(Record::as_ref), opt),
            Err(Error::Limit(_))
        ));
        assert!(!out.exists());
    }
    for opt in [
        Options {
            target_block_bytes: 0,
            ..tiny()
        },
        Options {
            max_file_bytes: 0,
            ..tiny()
        },
        Options {
            max_blocks: usize::MAX,
            ..tiny()
        },
        Options {
            max_index_bytes: usize::MAX,
            ..tiny()
        },
    ] {
        assert!(matches!(
            Table::open(dir.file(), opt),
            Err(Error::InvalidOptions)
        ));
        assert!(matches!(
            write_table(dir.0.join("invalid"), [], opt),
            Err(Error::InvalidOptions)
        ));
    }
}

#[test]
fn every_truncation_and_every_single_bit_flip_is_an_error() {
    let dir = Scratch::new();
    write(
        &dir.file(),
        &[record(b"a", Some(b"one"), 1), record(b"b", None, 2)],
        tiny(),
    );
    let bytes = fs::read(dir.file()).unwrap();
    for n in 0..bytes.len() {
        reject(&bytes[..n]);
    }
    for n in 0..bytes.len() {
        for bit in 0..8 {
            let mut bad = bytes.clone();
            bad[n] ^= 1 << bit;
            reject(&bad);
        }
    }
}

#[test]
fn repaired_footer_rejects_magic_version_reserved_extreme_lengths_and_counts() {
    let dir = Scratch::new();
    write(&dir.file(), &[record(b"a", None, 1)], tiny());
    let bytes = fs::read(dir.file()).unwrap();
    let f = bytes.len() - 64;
    for (offset, value) in [(0, 1), (8, 3), (12, 1)] {
        let mut bad = bytes.clone();
        bad[f + offset] = value;
        repair_footer(&mut bad);
        reject(&bad);
    }
    for offset in [16, 24, 32, 40, 48] {
        for value in [0u64, u64::MAX, u32::MAX as u64, 65_537] {
            let mut bad = bytes.clone();
            bad[f + offset..f + offset + 8].copy_from_slice(&value.to_le_bytes());
            repair_footer(&mut bad);
            reject(&bad);
        }
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    reject(&trailing);
}

#[test]
fn checksum_repaired_index_cannot_hide_data_or_allocate_unboundedly() {
    let dir = Scratch::new();
    let rows = [
        record(b"a", None, 1),
        record(b"c", None, 2),
        record(b"e", None, 3),
    ];
    write(
        &dir.file(),
        &rows,
        Options {
            target_block_bytes: 40,
            ..tiny()
        },
    );
    let bytes = fs::read(dir.file()).unwrap();
    let idx = index_start(&bytes);
    for entry in 0..3 {
        for (field, width) in [(0, 8), (8, 4), (12, 4), (16, 4), (20, 4)] {
            for value in [0u64, 1, u32::MAX as u64, u64::MAX] {
                let mut bad = bytes.clone();
                let p = idx + entry * 26 + field;
                bad[p..p + width].copy_from_slice(&value.to_le_bytes()[..width]);
                if bad == bytes {
                    continue;
                }
                repair_index(&mut bad);
                reject(&bad);
            }
        }
    }
    // Boundary order remains valid, checksums valid, but the first key is forged.
    let mut forged = bytes.clone();
    forged[idx + 24] = b'b';
    forged[idx + 25] = b'b';
    repair_index(&mut forged);
    assert!(matches!(reject(&forged), Error::Boundary));
    let mut overlapping = bytes.clone();
    overlapping[idx + 26 + 24] = b'a';
    repair_index(&mut overlapping);
    assert!(matches!(reject(&overlapping), Error::Order));
}

#[test]
fn repaired_data_checksums_do_not_bypass_order_or_index_crosscheck() {
    let dir = Scratch::new();
    let rows = [
        record(b"a", None, 1),
        record(b"b", None, 2),
        record(b"c", None, 3),
    ];
    write(&dir.file(), &rows, Options::default());
    let original = fs::read(dir.file()).unwrap();
    for new_key in *b"az" {
        let mut bytes = original.clone();
        let start = 37;
        bytes[start + 32] = new_key;
        let crc = crc32(&bytes[start..start + 33]);
        bytes[start + 33..start + 37].copy_from_slice(&crc.to_le_bytes());
        let end = index_start(&bytes) - 4;
        let crc = crc32(&bytes[..end]);
        bytes[end..end + 4].copy_from_slice(&crc.to_le_bytes());
        assert!(matches!(reject(&bytes), Error::Order));
    }
    let mut bytes = original;
    bytes[32] = b'0';
    let crc = crc32(&bytes[..33]);
    bytes[33..37].copy_from_slice(&crc.to_le_bytes());
    let end = index_start(&bytes) - 4;
    let crc = crc32(&bytes[..end]);
    bytes[end..end + 4].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(reject(&bytes), Error::Boundary));
}

#[test]
fn later_selected_block_corruption_is_error_and_iterator_fuses() {
    let dir = Scratch::new();
    write(&dir.file(), &[record(b"a", Some(b"value"), 1)], tiny());
    let mut table = Table::open(dir.file(), tiny()).unwrap();
    let mut bytes = fs::read(dir.file()).unwrap();
    bytes[33] ^= 1;
    fs::write(dir.file(), bytes).unwrap();
    assert!(matches!(table.get(b"a"), Err(Error::Checksum("block"))));
    let mut iter = table.iter();
    assert!(iter.next().unwrap().is_err());
    assert!(iter.next().is_none());
    assert!(iter.next().is_none());
}

#[test]
fn deterministic_corpus_matches_independent_source_map() {
    let mut state = 424242u64;
    for case in 0..100 {
        let dir = Scratch::new();
        let mut source = BTreeMap::new();
        for n in 0..100 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let key = (state % 1000).to_be_bytes().to_vec();
            let value = if state.is_multiple_of(5) {
                None
            } else {
                Some(vec![state as u8; (state % 120) as usize])
            };
            source.insert(
                key.clone(),
                Record {
                    key,
                    value,
                    sequence: n + 1,
                },
            );
        }
        let rows: Vec<_> = source.values().cloned().collect();
        let options = Options {
            target_block_bytes: 40 + case * 11,
            ..tiny()
        };
        write(&dir.file(), &rows, options);
        let mut table = Table::open(dir.file(), options).unwrap();
        assert_eq!(table.iter().collect::<Result<Vec<_>, _>>().unwrap(), rows);
        for key in 0..1000u64 {
            let key = key.to_be_bytes();
            assert_eq!(
                table.get(&key).unwrap(),
                source.get(key.as_slice()).cloned()
            );
        }
    }
}

#[test]
fn independent_python_golden_exact_bytes_and_reader() {
    let hex = include_str!("fixtures/table-v1.hex");
    let bytes: Vec<u8> = hex
        .split_whitespace()
        .map(|s| u8::from_str_radix(s, 16).unwrap())
        .collect();
    let rows = [
        record(b"", Some(b""), 1),
        record(b"a", None, u64::MAX),
        record(b"aa", Some(b"\0\xff"), 7),
    ];
    let dir = Scratch::new();
    write(&dir.file(), &rows, tiny());
    assert_eq!(fs::read(dir.file()).unwrap(), bytes);
    let mut table = Table::open(dir.file(), tiny()).unwrap();
    assert_eq!(table.iter().collect::<Result<Vec<_>, _>>().unwrap(), rows);
    assert_eq!(table.stats().file_bytes as usize, bytes.len());
    assert_eq!(FOOTER_BYTES, 64);
}

#[test]
fn before_after_range_and_validated_gap_are_absence() {
    let dir = Scratch::new();
    let rows = [record(b"a", Some(b""), 1), record(b"c", None, 2)];
    write(
        &dir.file(),
        &rows,
        Options {
            target_block_bytes: 40,
            ..tiny()
        },
    );
    let mut table = Table::open(dir.file(), tiny()).unwrap();
    for key in [b"".as_slice(), b"0", b"aa", b"b", b"d", b"\xff"] {
        assert_eq!(table.get(key).unwrap(), None);
    }
    for row in rows {
        assert_eq!(table.get(&row.key).unwrap(), Some(row));
    }
}

#[test]
fn truncation_after_open_reports_error_and_small_file_budget_precedes_footer_parse() {
    let dir = Scratch::new();
    write(&dir.file(), &[record(b"a", None, 1)], tiny());
    let mut table = Table::open(dir.file(), tiny()).unwrap();
    let file = fs::OpenOptions::new().write(true).open(dir.file()).unwrap();
    file.set_len(20).unwrap();
    assert!(matches!(table.get(b"a"), Err(Error::Truncated(_))));
    file.set_len(1000).unwrap();
    assert!(matches!(
        Table::open(
            dir.file(),
            Options {
                max_file_bytes: 999,
                ..tiny()
            }
        ),
        Err(Error::Limit("file bytes"))
    ));
}
