use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use stratum_background::{Background, Error, Event, Fault, Kind, Observer, Options};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn directory(label: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "background-{label}-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).unwrap();
    path.join("db")
}
fn options() -> Options {
    let mut o = Options::default();
    o.engine.flush_entries = 2;
    o.engine.memory.max_entries = 4;
    o.engine.memory.max_payload_bytes = 1024;
    o.engine.table.max_index_bytes = 4096;
    o.engine.max_total_index_bytes = 64 * 1024;
    o.engine.max_total_filter_bytes = 64 * 1024;
    o
}
fn clean(db: &mut Background) {
    db.drain();
    assert!(db.take_failures().is_empty());
}
fn write(db: &mut Background, key: &[u8], value: Option<&[u8]>) -> u64 {
    loop {
        let result = match value {
            Some(v) => db.put(key, v),
            None => db.delete(key),
        };
        match result {
            Ok(s) => return s,
            Err(Error::Backpressure) => clean(db),
            Err(e) => panic!("{e}"),
        }
    }
}
fn flush(db: &mut Background) {
    clean(db);
    assert!(db.flush().unwrap());
    clean(db);
}
fn compact(db: &mut Background) {
    let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
    assert!(db.compact(&ids).unwrap());
    clean(db);
}
struct Gate(Arc<(Mutex<bool>, Condvar)>);
impl Drop for Gate {
    fn drop(&mut self) {
        release(self);
    }
}
fn hold(kind: Kind) -> (Observer, mpsc::Receiver<()>, Gate) {
    let (tx, rx) = mpsc::channel();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let worker = Arc::clone(&gate);
    let observer: Observer = Arc::new(move |event, identity| {
        if event == Event::Started && identity.kind == kind {
            tx.send(()).unwrap();
            let (lock, wake) = &*worker;
            let mut open = lock.lock().unwrap();
            while !*open {
                open = wake.wait(open).unwrap();
            }
        }
    });
    (observer, rx, Gate(gate))
}
fn release(gate: &Gate) {
    let (lock, wake) = &*gate.0;
    *lock.lock().unwrap() = true;
    wake.notify_all();
}
#[test]
fn twelve_cycles_independent_map_bounded_memory_and_two_reopens() {
    let path = directory("cycles");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    let mut oracle = BTreeMap::new();
    let mut last = 0;
    for cycle in 0..12u8 {
        for n in 0..5u8 {
            let key = vec![n % 3];
            let value = if (cycle + n) % 4 == 0 {
                None
            } else {
                Some(vec![cycle, n])
            };
            last += 1;
            assert_eq!(write(&mut db, &key, value.as_deref()), last);
            oracle.insert(key, value);
            let u = db.usage();
            assert!(u.generations <= 2);
            assert!(u.immutable_payload_bytes <= o.engine.memory.max_payload_bytes);
            assert!(u.charged_index_bytes <= o.engine.max_total_index_bytes);
            for (k, v) in &oracle {
                assert_eq!(&db.get(k).unwrap(), v);
            }
        }
        flush(&mut db);
        compact(&mut db);
        db.cleanup().unwrap();
        assert_eq!(db.table_info().len(), 1);
    }
    let report = db.shutdown();
    assert!(report.failures.is_empty());
    assert!(report.stats.installed >= 24);
    assert!(report.peak_outstanding <= 2);
    for _ in 0..2 {
        let mut sync = stratum_engine::Engine::open(&path, o.engine).unwrap();
        assert_eq!(sync.last_sequence(), last);
        for (k, v) in &oracle {
            assert_eq!(&sync.get(k).unwrap(), v);
        }
    }
}
#[test]
fn slow_worker_saturation_rejects_before_append_and_reads_never_gap() {
    let path = directory("slow");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"old", b"v1").unwrap();
    db.put(b"stable", b"s").unwrap();
    let (observer, started, gate) = hold(Kind::Flush);
    db.observe(observer);
    db.flush().unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(db.get(b"old").unwrap(), Some(b"v1".to_vec()));
    db.put(b"old", b"v2").unwrap();
    db.delete(b"stable").unwrap();
    let seq = db.last_sequence();
    let usage = db.usage();
    for _ in 0..20 {
        assert!(matches!(
            db.put(b"rejected", b"x"),
            Err(Error::Backpressure)
        ));
        assert_eq!(db.last_sequence(), seq);
        assert_eq!(db.usage().active_payload_bytes, usage.active_payload_bytes);
        assert_eq!(db.get(b"old").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(db.get(b"stable").unwrap(), None);
    }
    release(&gate);
    clean(&mut db);
    assert_eq!(db.get(b"old").unwrap(), Some(b"v2".to_vec()));
    let owned = db.get(b"old").unwrap().unwrap();
    flush(&mut db);
    compact(&mut db);
    assert_eq!(owned, b"v2");
    assert_eq!(db.get(b"stable").unwrap(), None);
}
#[test]
fn queue_full_preflight_prevents_rotation() {
    let path = directory("full");
    let mut o = options();
    o.outstanding = 1;
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"a", b"a").unwrap();
    flush(&mut db);
    db.put(b"b", b"b").unwrap();
    db.put(b"c", b"c").unwrap();
    let (observer, started, gate) = hold(Kind::Compaction);
    db.observe(observer);
    db.compact(&db.table_info().iter().map(|t| t.id).collect::<Vec<_>>())
        .unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    let before = db.usage();
    let seq = db.last_sequence();
    assert!(matches!(db.flush(), Err(Error::Backpressure)));
    assert!(matches!(db.put(b"d", b"d"), Err(Error::Backpressure)));
    assert_eq!(db.usage().generations, before.generations);
    assert_eq!(db.last_sequence(), seq);
    release(&gate);
    clean(&mut db);
    write(&mut db, b"d", Some(b"d"));
}
#[test]
fn flush_and_compaction_complete_in_both_orders() {
    for held in [Kind::Flush, Kind::Compaction] {
        let path = directory("order");
        let o = options();
        let mut db = Background::open(&path, o).unwrap();
        db.put(b"k", b"old").unwrap();
        db.put(b"keep", b"v").unwrap();
        flush(&mut db);
        let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
        let (observer, started, gate) = hold(held);
        db.observe(observer);
        if held == Kind::Compaction {
            db.compact(&ids).unwrap();
            started.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        db.delete(b"k").unwrap();
        db.put(b"new", b"n").unwrap();
        db.flush().unwrap();
        if held == Kind::Flush {
            started.recv_timeout(Duration::from_secs(5)).unwrap();
            db.compact(&ids).unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while db.outstanding() != 1 {
            db.poll();
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert_eq!(db.get(b"k").unwrap(), None);
        assert_eq!(db.get(b"new").unwrap(), Some(b"n".to_vec()));
        release(&gate);
        clean(&mut db);
        assert_eq!(db.get(b"k").unwrap(), None);
        let seq = db.last_sequence();
        db.shutdown();
        let mut reopened = stratum_engine::Engine::open(&path, o.engine).unwrap();
        assert_eq!(reopened.get(b"k").unwrap(), None);
        assert_eq!(reopened.last_sequence(), seq);
    }
}
#[test]
fn worker_failures_preserve_acknowledged_wal_and_explicit_retry() {
    for fault in [
        Fault::WriteAfter(0),
        Fault::WriteAfter(10),
        Fault::FileSync,
        Fault::DirectorySync,
    ] {
        let path = directory("fault");
        let o = options();
        let mut db = Background::open(&path, o).unwrap();
        assert_eq!(db.put(b"a", b"ack").unwrap(), 1);
        db.inject_fault(fault);
        db.flush().unwrap();
        db.drain();
        assert_eq!(db.get(b"a").unwrap(), Some(b"ack".to_vec()));
        assert!(matches!(db.put(b"b", b"x"), Err(Error::MaintenancePending)));
        assert_eq!(db.last_sequence(), 1);
        assert_eq!(db.take_failures().len(), 1);
        assert_eq!(db.usage().pending, 0);
        assert!(db.usage().immutable_payload_bytes > 0);
        if fault == Fault::WriteAfter(10) {
            assert_eq!(db.stats().output_bytes, 10);
        }
        flush(&mut db);
        assert_eq!(db.get(b"a").unwrap(), Some(b"ack".to_vec()));
        db.shutdown();
        for _ in 0..2 {
            let mut reopened = stratum_engine::Engine::open(&path, o.engine).unwrap();
            assert_eq!(reopened.get(b"a").unwrap(), Some(b"ack".to_vec()));
        }
    }
}
#[test]
fn compaction_failure_keeps_inputs_and_tombstones() {
    let path = directory("compaction-fault");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"k", b"old").unwrap();
    flush(&mut db);
    db.delete(b"k").unwrap();
    flush(&mut db);
    let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
    db.inject_fault(Fault::WriteAfter(5));
    db.compact(&ids).unwrap();
    db.drain();
    assert_eq!(db.take_failures().len(), 1);
    assert_eq!(
        db.table_info().iter().map(|t| t.id).collect::<Vec<_>>(),
        ids
    );
    assert_eq!(db.get(b"k").unwrap(), None);
    compact(&mut db);
    db.shutdown();
    let mut reopened = stratum_engine::Engine::open(&path, o.engine).unwrap();
    assert_eq!(reopened.get(b"k").unwrap(), None);
    assert_eq!(reopened.last_sequence(), 2);
}
#[test]
fn hot_key_threshold_counts_mutations_and_shutdown_resolves_work() {
    let path = directory("hot");
    let mut o = options();
    o.engine.flush_entries = 1;
    let mut db = Background::open(&path, o).unwrap();
    for n in 0..30u8 {
        assert_eq!(write(&mut db, b"hot", Some(&[n])), u64::from(n) + 1);
    }
    db.drain();
    db.flush().unwrap();
    let report = db.shutdown();
    assert!(report.failures.is_empty());
    assert_eq!(report.stats.installed, 30);
    let mut reopened = stratum_engine::Engine::open(&path, o.engine).unwrap();
    assert_eq!(reopened.get(b"hot").unwrap(), Some(vec![29]));
    assert_eq!(reopened.last_sequence(), 30);
}
#[test]
fn drop_joins_but_keeps_uninstalled_wal_for_recovery() {
    let path = directory("drop");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"k", b"ack").unwrap();
    db.flush().unwrap();
    drop(db);
    let mut reopened = Background::open(&path, o).unwrap();
    assert_eq!(reopened.get(b"k").unwrap(), Some(b"ack".to_vec()));
    flush(&mut reopened);
    assert_eq!(reopened.last_sequence(), 1);
}
#[test]
fn worker_panic_is_an_owned_failure_and_cancellation_consumes_work() {
    let path = directory("panic");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"k", b"ack").unwrap();
    db.observe(Arc::new(|event, _| {
        if event == Event::Started {
            panic!("diagnostic panic");
        }
    }));
    db.flush().unwrap();
    db.drain();
    assert_eq!(db.take_failures().len(), 1);
    assert_eq!(db.usage().pending, 0);
    assert_eq!(db.get(b"k").unwrap(), Some(b"ack".to_vec()));
    drop(db);
    let mut owner = stratum_engine::background::Owner::open(&path, o.engine).unwrap();
    let work = owner.prepare_flush(None, None).unwrap().unwrap();
    assert_eq!(work.identity().sequences.first, 1);
    assert_eq!(work.identity().sequences.last, 1);
    owner.cancel(work).unwrap();
    assert_eq!(owner.usage().pending, 0);
    assert!(owner.has_frozen());
    owner.cleanup().unwrap();
}
#[test]
fn catalog_failure_requires_recovery_without_losing_ack() {
    for fault in [
        stratum_engine::Fault::CatalogWrite,
        stratum_engine::Fault::CatalogSync,
    ] {
        let path = directory("catalog");
        let o = options();
        let mut db = Background::open(&path, o).unwrap();
        db.put(b"k", b"ack").unwrap();
        db.flush().unwrap();
        db.inject_catalog_fault(fault);
        db.drain();
        assert_eq!(db.take_failures().len(), 1);
        assert!(db.get(b"k").is_err());
        drop(db);
        for _ in 0..2 {
            let mut reopened = Background::open(&path, o).unwrap();
            assert_eq!(reopened.get(b"k").unwrap(), Some(b"ack".to_vec()));
            assert_eq!(reopened.last_sequence(), 1);
        }
    }
}
#[test]
fn retirement_failure_is_maintenance_after_durable_install() {
    for fault in [Fault::WalRetire, Fault::WalRetireSync] {
        let path = directory("retire");
        let o = options();
        let mut db = Background::open(&path, o).unwrap();
        db.put(b"k", b"ack").unwrap();
        db.inject_fault(fault);
        db.flush().unwrap();
        db.drain();
        assert_eq!(db.take_failures().len(), 1);
        assert_eq!(db.usage().immutable_payload_bytes, 0);
        assert_eq!(db.stats().installed, 1);
        assert_eq!(db.get(b"k").unwrap(), Some(b"ack".to_vec()));
        assert_eq!(db.put(b"next", b"ack2").unwrap(), 2);
        db.cleanup().unwrap();
        db.shutdown();
        for _ in 0..2 {
            let mut reopened = Background::open(&path, o).unwrap();
            assert_eq!(reopened.get(b"k").unwrap(), Some(b"ack".to_vec()));
            assert_eq!(reopened.get(b"next").unwrap(), Some(b"ack2".to_vec()));
        }
    }
}
#[test]
fn metadata_admission_precedes_reservation_and_tracks_cursor_overlap() {
    let path = directory("metadata");
    let mut o = options();
    o.engine.max_total_index_bytes = 4096;
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"k", b"v").unwrap();
    flush(&mut db);
    let live = db.usage().charged_index_bytes;
    assert!(live > 0);
    let (observer, started, gate) = hold(Kind::Flush);
    db.observe(observer);
    db.put(b"next", b"v").unwrap();
    db.flush().unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        db.usage().charged_index_bytes,
        o.engine.max_total_index_bytes
    );
    let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
    let before = db.usage().pending;
    assert!(matches!(
        db.compact(&ids),
        Err(Error::Maintenance(stratum_engine::Error::Limit(_)))
    ));
    assert_eq!(db.usage().pending, before);
    release(&gate);
    clean(&mut db);
    compact(&mut db);
}
#[test]
fn recovered_hot_wal_range_includes_overwritten_original_sequences() {
    let path = directory("range");
    let mut o = options();
    o.engine.flush_entries = 4;
    let mut db = Background::open(&path, o).unwrap();
    for n in 0..4 {
        db.put(b"same", &[n]).unwrap();
    }
    drop(db);
    let mut owner = stratum_engine::background::Owner::open(&path, o.engine).unwrap();
    let work = owner.prepare_flush(None, None).unwrap().unwrap();
    let identity = work.identity();
    assert_eq!(
        identity.sequences,
        stratum_background::SequenceRange { first: 1, last: 4 }
    );
    assert!(identity.wal_id.is_some());
    owner.install(work.execute()).unwrap();
    assert_eq!(owner.last_sequence(), 4);
}
#[test]
fn job_lease_holds_database_lock_beyond_foreground_owner() {
    let path = directory("owner-lease");
    let o = options();
    let mut owner = stratum_engine::background::Owner::open(&path, o.engine).unwrap();
    owner.mutate(b"k", Some(b"v")).unwrap();
    let work = owner.prepare_flush(None, None).unwrap().unwrap();
    drop(owner);
    assert!(matches!(
        stratum_engine::Engine::open(&path, o.engine),
        Err(stratum_engine::Error::Locked)
    ));
    let finished = work.execute();
    assert!(matches!(
        stratum_engine::Engine::open(&path, o.engine),
        Err(stratum_engine::Error::Locked)
    ));
    drop(finished);
    let mut recovered = stratum_engine::Engine::open(&path, o.engine).unwrap();
    assert_eq!(recovered.get(b"k").unwrap(), Some(b"v".to_vec()));
}
#[test]
fn partial_compaction_retains_tombstone_over_unselected_older_value() {
    let path = directory("partial");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"k", b"old").unwrap();
    flush(&mut db);
    db.delete(b"k").unwrap();
    flush(&mut db);
    let newest = db.table_info().last().unwrap().id;
    db.compact(&[newest]).unwrap();
    clean(&mut db);
    assert_eq!(db.get(b"k").unwrap(), None);
    db.shutdown();
    for _ in 0..2 {
        let mut db = Background::open(&path, o).unwrap();
        assert_eq!(db.get(b"k").unwrap(), None);
    }
}
#[test]
fn failed_shutdown_retains_replayable_wal() {
    let path = directory("failed-shutdown");
    let o = options();
    let mut db = Background::open(&path, o).unwrap();
    db.put(b"k", b"durable").unwrap();
    db.inject_fault(Fault::FileSync);
    db.flush().unwrap();
    let report = db.shutdown();
    assert_eq!(report.failures.len(), 1);
    assert!(report.usage.immutable_payload_bytes > 0);
    for _ in 0..2 {
        let mut db = Background::open(&path, o).unwrap();
        assert_eq!(db.get(b"k").unwrap(), Some(b"durable".to_vec()));
    }
}
#[test]
fn configured_l0_policy_runs_in_background_before_later_mutation() {
    let path = directory("policy");
    let mut o = options();
    o.engine.compaction.l0_trigger = 2;
    let mut db = Background::open(&path, o).unwrap();
    for n in 0..24u8 {
        write(&mut db, b"k", Some(&[n]));
    }
    clean(&mut db);
    db.flush().unwrap();
    clean(&mut db);
    db.compact_if_needed().unwrap();
    clean(&mut db);
    assert!(db.table_info().len() <= 2);
    assert_eq!(db.get(b"k").unwrap(), Some(vec![23]));
    db.shutdown();
    let mut reopened = Background::open(&path, o).unwrap();
    assert_eq!(reopened.get(b"k").unwrap(), Some(vec![23]));
}
#[test]
fn output_file_and_block_limits_retain_acknowledged_inputs() {
    for blocks in [false, true] {
        let path = directory("output-limit");
        let mut o = options();
        if blocks {
            o.engine.table.max_blocks = 0;
        } else {
            o.engine.table.max_file_bytes = 64;
        }
        let mut db = Background::open(&path, o).unwrap();
        db.put(b"k", b"ack").unwrap();
        db.flush().unwrap();
        db.drain();
        assert_eq!(db.take_failures().len(), 1);
        assert_eq!(db.get(b"k").unwrap(), Some(b"ack".to_vec()));
        drop(db);
        let mut recovered = Background::open(&path, o).unwrap();
        assert_eq!(recovered.get(b"k").unwrap(), Some(b"ack".to_vec()));
        assert_eq!(recovered.last_sequence(), 1);
    }
}
