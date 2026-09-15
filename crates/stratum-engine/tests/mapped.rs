use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use stratum_engine::{CompactionFault, Engine, Options};
static ID: AtomicU64 = AtomicU64::new(0);
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        fs::create_dir_all(&root).unwrap();
        loop {
            let p = root.join(format!(
                "engine-mapped-{}-{}",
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
}
impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn options() -> Options {
    Options {
        flush_entries: 8,
        ..Options::default()
    }
}
#[allow(unsafe_code)]
fn open(path: &std::path::Path, options: Options) -> Engine {
    // SAFETY: tests own private directories and never overwrite/truncate tables,
    // including while pins remain after engine close. Cleanup only unlinks.
    unsafe { Engine::open_mapped(path, options).unwrap() }
}
#[test]
fn cached_get_compaction_retirement_pin_and_two_reopens() {
    let dir = Scratch::new();
    let mut e = open(&dir.0, options());
    e.put(b"k", b"old").unwrap();
    e.flush().unwrap();
    let id = e.table_info()[0].id;
    let pin = e.pin_mapped_table(id).unwrap();
    let borrowed = pin.iter().next().unwrap().unwrap();
    let old_usage = e.mapped_usage();
    for _ in 0..100 {
        assert_eq!(e.get(b"k").unwrap(), Some(b"old".to_vec()));
        assert_eq!(e.mapped_usage(), old_usage);
    }
    e.put(b"k", b"new").unwrap();
    e.put(b"z", b"").unwrap();
    e.flush().unwrap();
    let ids: Vec<_> = e.table_info().iter().map(|t| t.id).collect();
    e.compact_selected(&ids).unwrap();
    assert_eq!(e.get(b"k").unwrap(), Some(b"new".to_vec()));
    assert_eq!(pin.get(b"k").unwrap().unwrap().value, Some(b"old".to_vec()));
    assert_eq!(e.mapped_usage().readers, 2);
    e.cleanup().unwrap();
    assert!(!dir.0.join(format!("{id:020}.sst")).exists());
    assert_eq!(borrowed.value, Some(b"old".as_slice()));
    assert_eq!(pin.get(b"k").unwrap().unwrap().value, Some(b"old".to_vec()));
    let usage = e.mapped_usage();
    drop(pin);
    assert_eq!(e.mapped_usage().readers, 1);
    assert!(e.mapped_usage().file_bytes < usage.file_bytes);
    assert!(e.compaction_stats().input_read_bytes > 0);
    drop(e);
    for _ in 0..2 {
        let mut e = open(&dir.0, options());
        assert_eq!(e.get(b"k").unwrap(), Some(b"new".to_vec()));
        assert_eq!(e.get(b"z").unwrap(), Some(vec![]));
    }
}
#[test]
fn pin_outlives_engine_owned_get_outlives_pin() {
    let dir = Scratch::new();
    let mut e = open(&dir.0, options());
    e.put(b"k", b"value").unwrap();
    e.flush().unwrap();
    let pin = e.pin_mapped_table(e.table_info()[0].id).unwrap();
    let result = pin.get(b"k").unwrap();
    drop(e);
    assert_eq!(pin.get(b"k").unwrap(), result);
    drop(pin);
    assert_eq!(result.unwrap().value, Some(b"value".to_vec()));
}
#[test]
fn mapped_and_buffered_engine_sequences_tombstones_and_fault_recovery() {
    let dir = Scratch::new();
    let mut e = open(&dir.0, options());
    e.put(b"k", b"v1").unwrap();
    e.flush().unwrap();
    e.delete(b"k").unwrap();
    e.put(b"empty", b"").unwrap();
    e.flush().unwrap();
    assert_eq!(e.get(b"k").unwrap(), None);
    assert_eq!(e.get(b"empty").unwrap(), Some(vec![]));
    let ids: Vec<_> = e.table_info().iter().map(|t| t.id).collect();
    e.inject_compaction_fault(CompactionFault::CatalogSync);
    assert!(e.compact_selected(&ids).is_err());
    drop(e);
    let mut ordinary = Engine::open(&dir.0, options()).unwrap();
    assert_eq!(ordinary.get(b"k").unwrap(), None);
    assert_eq!(ordinary.get(b"empty").unwrap(), Some(vec![]));
    assert_eq!(ordinary.mapped_usage().readers, 0);
    drop(ordinary);
    let mut mapped = open(&dir.0, options());
    assert_eq!(mapped.get(b"k").unwrap(), None);
    assert_eq!(mapped.get(b"empty").unwrap(), Some(vec![]));
}
#[test]
fn retained_pins_charge_metadata_after_catalog_removal() {
    let dir = Scratch::new();
    let mut opts = options();
    opts.max_total_index_bytes = 80;
    let mut e = open(&dir.0, opts);
    e.put(b"k", b"old").unwrap();
    e.flush().unwrap();
    let pin = e.pin_mapped_table(e.table_info()[0].id).unwrap();
    e.put(b"k", b"new").unwrap();
    e.flush().unwrap();
    let ids: Vec<_> = e.table_info().iter().map(|t| t.id).collect();
    e.compact_selected(&ids).unwrap();
    // One live 26-byte index plus one retired 26-byte index. Both remain charged.
    assert_eq!(e.mapped_usage().index_bytes, 52);
    assert_eq!(e.mapped_usage().readers, 2);
    let ids: Vec<_> = e.table_info().iter().map(|t| t.id).collect();
    e.compact_selected(&ids).unwrap();
    assert_eq!(e.mapped_usage().index_bytes, 52);
    drop(pin);
    assert_eq!(e.mapped_usage().index_bytes, 26);
}
#[test]
#[allow(unsafe_code)]
fn mapped_constructor_rejects_total_virtual_bytes_budget() {
    let dir = Scratch::new();
    let mut e = Engine::open(&dir.0, options()).unwrap();
    e.put(b"k", b"v").unwrap();
    e.flush().unwrap();
    let size = e.table_info()[0].file_bytes;
    drop(e);
    let mut opts = options();
    opts.compaction.max_disk_bytes = size - 1;
    // SAFETY: immutable private fixture, even during unsuccessful construction.
    assert!(unsafe { Engine::open_mapped(&dir.0, opts) }.is_err());
    opts.compaction.max_disk_bytes = size;
    let e = open(&dir.0, opts);
    assert_eq!(e.mapped_usage().file_bytes, size);
}

#[test]
#[ignore = "isolated process mapping counters; qualification runs explicitly"]
fn isolated_get_never_remaps_and_final_pin_releases_mapping() {
    let dir = Scratch::new();
    let mut e = open(&dir.0, options());
    e.put(b"k", b"value").unwrap();
    e.flush().unwrap();
    let pin = e.pin_mapped_table(e.table_info()[0].id).unwrap();
    let before = stratum_mmap::mapping_work();
    for _ in 0..1000 {
        assert_eq!(e.get(b"k").unwrap(), Some(b"value".to_vec()));
    }
    assert_eq!(stratum_mmap::mapping_work(), before);
    drop(e);
    assert_eq!(stratum_mmap::mapping_work(), before);
    drop(pin);
    let after = stratum_mmap::mapping_work();
    assert_eq!(after.closed, before.closed + 1);
    assert_eq!(after.opened, before.opened);
    assert_eq!(after.close_failures, 0);
    println!("before_1000_gets={before:?} after_engine_and_pin_drop={after:?}");
}

#[test]
fn pinned_retired_metadata_blocks_new_mapping_until_pins_drop() {
    let dir = Scratch::new();
    let mut opts = options();
    opts.max_total_index_bytes = 80;
    let mut e = open(&dir.0, opts);
    e.put(b"k", b"old").unwrap();
    e.flush().unwrap();
    let oldest = e.pin_mapped_table(e.table_info()[0].id).unwrap();
    e.put(b"k", b"new").unwrap();
    e.flush().unwrap();
    let ids: Vec<_> = e.table_info().iter().map(|t| t.id).collect();
    e.compact_selected(&ids).unwrap();
    let second = e.pin_mapped_table(e.table_info()[0].id).unwrap();
    let id = e.table_info()[0].id;
    e.compact_selected(&[id]).unwrap();
    assert_eq!(e.mapped_usage().index_bytes, 78);
    let id = e.table_info()[0].id;
    assert!(e.compact_selected(&[id]).is_err());
    assert_eq!(e.mapped_usage().index_bytes, 78);
    assert_eq!(
        oldest.get(b"k").unwrap().unwrap().value,
        Some(b"old".to_vec())
    );
    drop(oldest);
    drop(second);
    drop(e);
    let mut e = open(&dir.0, opts);
    assert_eq!(e.get(b"k").unwrap(), Some(b"new".to_vec()));
    assert_eq!(e.mapped_usage().index_bytes, 26);
}
