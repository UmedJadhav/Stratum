use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use stratum_format::crc32;
use stratum_mmap::{MappedTable, Mapping, mapping_work};
use stratum_table::{FilterMode, Options, Record, Table, write_table};
static ID: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&root).unwrap();
        loop {
            let path = root.join(format!(
                "mmap-test-{}-{}",
                std::process::id(),
                ID.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => panic!("{e}"),
            }
        }
    }
    fn path(&self) -> PathBuf {
        self.0.join("table.sst")
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn open(path: &Path) -> MappedTable {
    // SAFETY: each fixture owns its private directory and mutates only before
    // open or after all owners drop. Unlink is permitted while pinned.
    unsafe { MappedTable::open(path, Options::default()).unwrap() }
}
fn rows() -> Vec<Record> {
    [b"".as_slice(), b"a", b"aa", b"ab", b"z", &[0xff]]
        .into_iter()
        .enumerate()
        .map(|(n, key)| Record {
            key: key.to_vec(),
            sequence: u64::MAX - n as u64,
            value: match n % 3 {
                0 => None,
                1 => Some(vec![]),
                _ => Some(vec![n as u8; 61]),
            },
        })
        .collect()
}
fn write(path: &Path, records: &[Record]) {
    write_table(
        path,
        records.iter().map(Record::as_ref),
        Options {
            target_block_bytes: 80,
            ..Options::default()
        },
    )
    .unwrap();
}

#[test]
fn buffered_mapped_and_source_oracles() {
    let dir = Scratch::new();
    let source = rows();
    write(&dir.path(), &source);
    let mapped = open(&dir.path());
    let mut buffered = Table::open(dir.path(), Options::default()).unwrap();
    assert_eq!(
        mapped
            .iter()
            .map(|r| Record::from(r.unwrap()))
            .collect::<Vec<_>>(),
        source
    );
    assert_eq!(
        buffered.iter().collect::<Result<Vec<_>, _>>().unwrap(),
        source
    );
    let oracle: BTreeMap<_, _> = source.iter().map(|r| (r.key.clone(), r.clone())).collect();
    for key in
        source
            .iter()
            .map(|r| r.key.as_slice())
            .chain([b"b".as_slice(), b"aaa", b"zz", &[0xff, 0]])
    {
        for mode in [FilterMode::Enabled, FilterMode::Disabled] {
            assert_eq!(
                mapped.get_with_filter(key, mode).unwrap(),
                oracle.get(key).cloned()
            );
            assert_eq!(
                mapped.get_with_filter(key, mode).unwrap(),
                buffered.get_with_filter(key, mode).unwrap()
            );
        }
    }
    let owned = mapped.get(b"aa").unwrap();
    drop(mapped);
    assert_eq!(owned, oracle.get(b"aa".as_slice()).cloned());
}
#[test]
fn seed_808_independent_source_map() {
    let mut seed = 808u64;
    for case in 0..20 {
        let dir = Scratch::new();
        let mut map = BTreeMap::new();
        for n in 1..=100 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let key = ((seed >> 32) % 200) as u16;
            map.insert(
                key.to_be_bytes().to_vec(),
                Record {
                    key: key.to_be_bytes().to_vec(),
                    sequence: n,
                    value: if n % 7 == 0 {
                        None
                    } else {
                        Some(vec![case; n as usize % 33])
                    },
                },
            );
        }
        let source: Vec<_> = map.values().cloned().collect();
        write(&dir.path(), &source);
        let mapped = open(&dir.path());
        for n in 0..250u16 {
            let key = n.to_be_bytes();
            assert_eq!(mapped.get(&key).unwrap(), map.get(key.as_slice()).cloned());
        }
    }
}
#[test]
fn empty_and_tight_budgets() {
    let dir = Scratch::new();
    write(&dir.path(), &[]);
    let m = open(&dir.path());
    assert_eq!(m.iter().count(), 0);
    assert!(m.get(b"a").unwrap().is_none());
    drop(m);
    fs::write(dir.path(), []).unwrap();
    // SAFETY: immutable private fixture, including failed constructors.
    unsafe {
        assert!(MappedTable::open(dir.path(), Options::default()).is_err());
        assert!(Mapping::open(dir.path(), 100).is_err());
    }
    fs::remove_file(dir.path()).unwrap();
    write(&dir.path(), &rows());
    let stats = open(&dir.path()).stats();
    for opts in [
        Options {
            max_blocks: 0,
            ..Options::default()
        },
        Options {
            max_index_bytes: 0,
            ..Options::default()
        },
        Options {
            max_file_bytes: stats.file_bytes - 1,
            ..Options::default()
        },
        Options {
            max_file_bytes: u64::MAX,
            ..Options::default()
        },
    ] {
        // SAFETY: fixture remains immutable until returned owner drops.
        assert!(unsafe { MappedTable::open(dir.path(), opts) }.is_err());
    }
}
fn repair_footer(bytes: &mut [u8]) {
    let n = bytes.len();
    let c = crc32(&bytes[n - 64..n - 4]);
    bytes[n - 4..].copy_from_slice(&c.to_le_bytes());
}
fn reject(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).unwrap();
    // SAFETY: no live mapping exists when overwriting the fixture.
    assert!(unsafe { MappedTable::open(path, Options::default()) }.is_err());
    assert!(Table::open(path, Options::default()).is_err());
}
#[test]
fn every_prefix_bitflip_and_repaired_overflow_rejected() {
    let dir = Scratch::new();
    write(&dir.path(), &rows()[..2]);
    let original = fs::read(dir.path()).unwrap();
    for n in 0..original.len() {
        reject(&dir.path(), &original[..n]);
    }
    for n in 0..original.len() * 8 {
        let mut bytes = original.clone();
        bytes[n / 8] ^= 1 << (n % 8);
        reject(&dir.path(), &bytes);
    }
    let footer = original.len() - 64;
    for offset in [16, 24, 32, 40, 48] {
        let mut bytes = original.clone();
        bytes[footer + offset..footer + offset + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        repair_footer(&mut bytes);
        reject(&dir.path(), &bytes);
    }
    let index = u64::from_le_bytes(original[footer + 16..footer + 24].try_into().unwrap()) as usize;
    for offset in [0, 8, 12, 16, 20] {
        let mut bytes = original.clone();
        let width = if offset == 0 { 8 } else { 4 };
        bytes[index + offset..index + offset + width].fill(255);
        let c = crc32(&bytes[index..footer]);
        bytes[footer + 56..footer + 60].copy_from_slice(&c.to_le_bytes());
        repair_footer(&mut bytes);
        reject(&dir.path(), &bytes);
    }
}
#[test]
fn replacement_keeps_old_arc_and_borrow_alive_across_unlink() {
    let dir = Scratch::new();
    let source = rows();
    write(&dir.path(), &source);
    let old = Arc::new(open(&dir.path()));
    let pinned = Arc::clone(&old);
    let mut scan = pinned.iter();
    let first = scan.next().unwrap().unwrap();
    fs::remove_file(dir.path()).unwrap();
    let mut replacement = source.clone();
    replacement[0].value = Some(b"new".to_vec());
    write(&dir.path(), &replacement);
    let new = Arc::new(open(&dir.path()));
    drop(old);
    assert_eq!(Record::from(first), source[0]);
    assert_eq!(pinned.get(b"").unwrap(), Some(source[0].clone()));
    assert_eq!(new.get(b"").unwrap(), Some(replacement[0].clone()));
    assert_eq!(
        scan.map(|r| Record::from(r.unwrap())).collect::<Vec<_>>(),
        source[1..]
    );
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let old = &pinned;
            scope.spawn(move || assert_eq!(old.get(b"aa").unwrap().unwrap().key, b"aa"));
        }
    });
}
// Run this test alone for exact process-global counters and /proc resource checks.
#[test]
#[ignore = "isolated process resource accounting; qualification runs explicitly"]
fn isolated_open_close_and_constructor_failure_leak_check() {
    let dir = Scratch::new();
    write(&dir.path(), &rows());
    let original = fs::read(dir.path()).unwrap();
    let baseline = mapping_work();
    let fds = || fs::read_dir("/proc/self/fd").ok().map(|d| d.count());
    let before_fds = fds();
    for _ in 0..512 {
        let m = open(&dir.path());
        assert!(m.get(b"aa").unwrap().is_some());
    }
    let after = mapping_work();
    assert_eq!(after.opened - baseline.opened, 512);
    assert_eq!(after.closed - baseline.closed, 512);
    assert_eq!(after.close_failures, baseline.close_failures);
    assert_eq!(fds(), before_fds);
    let mut damaged = original;
    damaged[0] ^= 1;
    fs::write(dir.path(), &damaged).unwrap();
    for _ in 0..512 {
        assert!(unsafe { MappedTable::open(dir.path(), Options::default()) }.is_err());
    }
    let final_work = mapping_work();
    assert_eq!(final_work.opened - after.opened, 512);
    assert_eq!(final_work.closed - after.closed, 512);
    assert_eq!(final_work.close_failures, 0);
    assert_eq!(fds(), before_fds);
    #[cfg(target_os = "linux")]
    assert!(
        !fs::read_to_string("/proc/self/maps")
            .unwrap()
            .contains(dir.path().to_str().unwrap())
    );
    println!(
        "before={baseline:?} after={final_work:?} fd_before={before_fds:?} fd_after={:?}",
        fds()
    );
}

#[test]
fn v2_filter_equivalence_budget_and_false_negative_rejection() {
    let dir = Scratch::new();
    let source = rows();
    stratum_table::write_table_with_filter(
        dir.path(),
        source.iter().map(Record::as_ref),
        Options::default(),
        source.len() as u64,
    )
    .unwrap();
    let mapped = open(&dir.path());
    let mut buffered = Table::open(dir.path(), Options::default()).unwrap();
    assert!(mapped.has_filter());
    assert_eq!(mapped.filter_bytes(), buffered.filter_bytes());
    let budget = mapped.filter_bytes();
    for key in source
        .iter()
        .map(|r| r.key.as_slice())
        .chain([b"absent".as_slice()])
    {
        for mode in [FilterMode::Enabled, FilterMode::Disabled] {
            assert_eq!(
                mapped.get_with_filter(key, mode).unwrap(),
                buffered.get_with_filter(key, mode).unwrap()
            );
        }
    }
    unsafe {
        assert!(
            MappedTable::open_with_filter_budget(dir.path(), Options::default(), budget).is_ok()
        );
        assert!(
            MappedTable::open_with_filter_budget(dir.path(), Options::default(), budget - 1)
                .is_err()
        );
    }
    drop(mapped);
    drop(buffered);
    let mut bytes = fs::read(dir.path()).unwrap();
    let n = bytes.len();
    let filter_len = u32::from_le_bytes(bytes[n - 52..n - 48].try_into().unwrap()) as usize;
    let start = n - 64 - filter_len;
    // Bloom v1 header is 52 bytes; clear payload and repair filter CRC to create
    // syntactically valid metadata with semantic false negatives.
    bytes[start + 52..n - 68].fill(0);
    let crc = crc32(&bytes[start..n - 68]);
    bytes[n - 68..n - 64].copy_from_slice(&crc.to_le_bytes());
    reject(&dir.path(), &bytes);
}

#[test]
#[ignore = "isolated process mapping counters; qualification runs explicitly"]
fn isolated_invalid_options_never_map() {
    let dir = Scratch::new();
    write(&dir.path(), &rows());
    let before = mapping_work();
    for options in [
        Options {
            max_file_bytes: u64::MAX,
            ..Options::default()
        },
        Options {
            max_blocks: usize::MAX,
            ..Options::default()
        },
        Options {
            max_index_bytes: usize::MAX,
            ..Options::default()
        },
        Options {
            target_block_bytes: 0,
            ..Options::default()
        },
    ] {
        // SAFETY: private fixture remains immutable throughout all attempts.
        assert!(matches!(
            unsafe { MappedTable::open(dir.path(), options) },
            Err(stratum_table::Error::InvalidOptions)
        ));
    }
    assert!(matches!(
        unsafe { MappedTable::open_with_filter_budget(dir.path(), Options::default(), usize::MAX) },
        Err(stratum_table::Error::InvalidOptions)
    ));
    assert_eq!(mapping_work(), before);
    println!("invalid options and filter budget rejected before mapping: {before:?}");
}

#[test]
fn checked_work_counts_match_buffered_after_open_get_and_iteration() {
    let dir = Scratch::new();
    let source = rows();
    write(&dir.path(), &source);
    let m = open(&dir.path());
    let mut b = Table::open(dir.path(), Options::default()).unwrap();
    assert_eq!(m.read_work(), b.read_work());
    assert_eq!(m.read_work().blocks, 0);
    for r in &source {
        m.get(&r.key).unwrap();
        b.get(&r.key).unwrap();
    }
    assert_eq!(m.read_work(), b.read_work());
    assert_eq!(m.iter().count(), b.iter().count());
    assert_eq!(m.read_work(), b.read_work());
}
