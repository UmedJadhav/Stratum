//! Opt-in private, finite Background fixture. Actual synced writes/reopen;
//! logical policy ticks, no latency or general disk-telemetry claim.
use std::{
    error::Error as StdError,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, mpsc},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use stratum_admission::*;
use stratum_background::{Background, Event, Options};
type Result<T> = std::result::Result<T, Box<dyn StdError>>;
const OUTPUT: u64 = 64 * 1024;
const CAP: u64 = 4 * 1024 * 1024;
const RESERVE: u64 = 256 * 1024;

/// Only for this freshly created private directory, safe buffered Background,
/// disabled automatic maintenance and serialized owner. Reject nonregular entries.
/// No public reader/pin/file handles escape this fixture.
fn inventory(path: &Path, db: &Background) -> Result<DiskStats> {
    if db.outstanding() != 0 || db.usage().pending != 0 || db.stats().counters_incomplete {
        return Err("inventory unavailable: maintenance active or failed".into());
    }
    let mut total = 0_u64;
    for entry in fs::read_dir(path)? {
        let metadata = fs::symlink_metadata(entry?.path())?;
        if !metadata.is_file() {
            return Err("inventory requires regular files only".into());
        }
        total = total
            .checked_add(metadata.len())
            .ok_or("inventory overflow")?;
    }
    // Each bucket is an independently valid upper bound, not a fake zero or
    // filename-based claim of catalog membership. Deliberate triple counting.
    let disk = DiskStats {
        capacity: CAP,
        live: total,
        pinned_obsolete: total,
        retained_wal: total,
        expected_outputs: OUTPUT,
        reserve: RESERVE,
        complete: true,
    };
    disk.headroom(0)?;
    Ok(disk)
}
fn pressure(db: &Background) -> Result<Pressure> {
    let u = db.usage();
    let tables = db.table_info();
    let table_bytes = tables.iter().try_fold(0_u64, |n, t| {
        n.checked_add(t.file_bytes).ok_or("table bytes overflow")
    })?;
    Ok(Pressure {
        active_bytes: u64::try_from(u.active_payload_bytes)?,
        immutable_bytes: u64::try_from(u.immutable_payload_bytes)?,
        // All pending jobs upper-bound pending flushes. This profile runs only flush.
        pending_flushes: u64::try_from(u.pending)?,
        l0_overlap: u64::try_from(tables.iter().filter(|t| t.level == 0).count())?,
        // All table bytes + frozen payload upper-bound this fixture's flush debt.
        debt_bytes: table_bytes
            .checked_add(u64::try_from(u.immutable_payload_bytes)?)
            .ok_or("debt overflow")?,
    })
}
fn refresh(c: &mut Controller, db: &Background, path: &Path, tick: u64) -> Result<()> {
    c.observe_shard(0, tick, pressure(db)?)?;
    let disk = inventory(path, db)?;
    println!(
        "inventory tick={tick} each_bucket_upper_bytes={} reservation_headroom={} outstanding={}",
        disk.live,
        disk.headroom(c.snapshot().disk_reserved)?,
        db.outstanding()
    );
    c.observe_disk(tick, disk)?;
    Ok(())
}
fn request(tick: u64) -> Request {
    Request {
        connection: 1,
        shard: 0,
        bytes: 64,
        disk_bytes: OUTPUT,
        deadline: tick + 1,
    }
}
fn controller() -> Result<Controller> {
    let usage = Usage {
        count: 2,
        bytes: 128,
    };
    let generous = Watermark {
        recovery: OUTPUT,
        soft: OUTPUT * 2,
        hard: OUTPUT * 3,
    };
    Ok(Controller::new(Config {
        ingress: usage,
        connection: usage,
        shard: usage,
        storage: usage,
        maintenance: Usage {
            count: 1,
            bytes: OUTPUT,
        },
        max_connections: 1,
        shards: 1,
        watermarks: [
            Watermark {
                recovery: 256,
                soft: 512,
                hard: 1024,
            },
            Watermark {
                recovery: 0,
                soft: 1,
                hard: 2,
            },
            Watermark {
                recovery: 0,
                soft: 1,
                hard: 2,
            },
            Watermark {
                recovery: 16,
                soft: 32,
                hard: 64,
            },
            generous,
        ],
        slowdown_ticks: 2,
        max_stats_age: 1,
    })?)
}
fn options() -> Options {
    let mut o = Options {
        workers: 1,
        outstanding: 1,
        ..Options::default()
    };
    o.engine.memory.max_key_bytes = 32;
    o.engine.memory.max_value_bytes = 32;
    o.engine.memory.max_payload_bytes = 512;
    o.engine.memory.max_entries = 8;
    o.engine.flush_entries = 8; // Four total writes: no automatic rotation.
    o.engine.compaction.l0_trigger = 0;
    o.engine.compaction.max_output_bytes = OUTPUT;
    o.engine.compaction.max_disk_bytes = CAP;
    o.engine.table.max_file_bytes = OUTPUT;
    o
}
/// Unwind-safe gate: release the worker before Background's drop joins it.
struct Gate(Arc<(Mutex<bool>, Condvar)>);
impl Gate {
    fn release(&self) {
        let (lock, cv) = &*self.0;
        *lock.lock().unwrap() = true;
        cv.notify_all();
    }
}
impl Drop for Gate {
    fn drop(&mut self) {
        self.release();
    }
}
fn main() -> Result<()> {
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&scratch)?;
    let path = scratch.join(format!(
        "admission-real-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    fs::create_dir(&path)?; // Never reuse/delete an existing database.
    println!("REAL BACKGROUND FIXTURE: macOS/portable buffered sync; no performance claim");
    println!("database={}", path.display());
    let mut db = Background::open(&path, options())?;
    let mut c = controller()?;
    c.open_connection(1)?;
    let mut accepted = Vec::new();
    let mut rejected = Vec::new();
    for tick in 0..3 {
        refresh(&mut c, &db, &path, tick)?;
        let ticket = c.reserve(tick, request(tick))?;
        c.begin(tick, &ticket)?;
        let key = format!("accepted-{tick}");
        let sequence = db.put(key.as_bytes(), b"durable-value")?;
        println!("ack key={key} sequence={sequence}");
        // Publish actual usage/disk before releasing storage+response ownership.
        refresh(&mut c, &db, &path, tick)?;
        c.finish(&ticket, Terminal::Durable)?;
        accepted.push(key);
    }
    assert_eq!(c.snapshot(), Snapshot::default());
    refresh(&mut c, &db, &path, 3)?;
    let maintenance = c.reserve_maintenance(3, OUTPUT, OUTPUT)?;
    let gate = Gate(Arc::new((Mutex::new(false), Condvar::new())));
    let worker_gate = Arc::clone(&gate.0);
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    db.observe(Arc::new(move |event, _| {
        if event == Event::Started {
            started_tx.send(()).unwrap();
            let (lock, cv) = &*worker_gate;
            let released = lock.lock().unwrap();
            let (released, timeout) = cv
                .wait_timeout_while(released, Duration::from_secs(10), |r| !*r)
                .unwrap();
            assert!(
                *released && !timeout.timed_out(),
                "bounded fixture gate timed out"
            );
        }
    }));
    assert!(db.flush()?);
    started_rx.recv_timeout(Duration::from_secs(5))?;
    assert!(inventory(&path, &db).is_err());
    c.observe_shard(0, 4, pressure(&db)?)?;
    // Supply conservative profile bounds but mark the snapshot incomplete.
    // A directory scan cannot be asserted complete during a running worker.
    let mut incomplete = DiskStats {
        capacity: CAP,
        live: CAP,
        pinned_obsolete: CAP,
        retained_wal: CAP,
        expected_outputs: OUTPUT,
        reserve: RESERVE,
        complete: false,
    };
    c.observe_disk(4, incomplete)?;
    for key in ["rejected-3", "rejected-4"] {
        assert_eq!(c.reserve(4, request(4)).unwrap_err(), Error::Stopped);
        rejected.push(key);
    }
    assert_eq!(c.snapshot().ingress.count, 0);
    assert_eq!(c.snapshot().maintenance.count, 1);
    // Independently prove missing inventory rejects even without pressure stop.
    let mut inventory_probe = controller()?;
    inventory_probe.open_connection(1)?;
    inventory_probe.observe_shard(0, 4, Pressure::default())?;
    inventory_probe.observe_disk(4, incomplete)?;
    assert_eq!(
        inventory_probe.reserve(4, request(4)).unwrap_err(),
        Error::IncompleteStats
    );
    println!(
        "paused_flush: rejected_before_mutation=2 outstanding_maintenance=1 inventory=unavailable"
    );
    gate.release();
    db.drain();
    assert!(db.take_failures().is_empty());
    assert_eq!(db.outstanding(), 0);
    refresh(&mut c, &db, &path, 5)?;
    c.finish_maintenance(&maintenance)?;
    assert_eq!(c.shard_mode(0)?, Mode::Open);
    // Admission point has passed: a disconnect races with durable work.
    let ticket = c.reserve(5, request(5))?;
    c.begin(5, &ticket)?;
    assert_eq!(c.cancel(&ticket)?, Cancellation::Uncertain);
    assert_eq!(c.close_connection(1)?, (0, 1));
    assert_eq!(c.snapshot().ingress.count, 1);
    db.put(b"accepted-after-recovery", b"durable-value")?;
    refresh(&mut c, &db, &path, 5)?;
    assert_eq!(c.snapshot().uncertain, 1);
    c.finish(&ticket, Terminal::Durable)?;
    assert_eq!(
        c.finish(&ticket, Terminal::Durable),
        Err(Error::StaleTicket)
    );
    accepted.push("accepted-after-recovery".into());
    assert_eq!(c.snapshot(), Snapshot::default());
    let shutdown = db.shutdown();
    assert!(shutdown.failures.is_empty());
    let mut reopened = Background::open(&path, options())?;
    for key in &accepted {
        assert_eq!(
            reopened.get(key.as_bytes())?,
            Some(b"durable-value".to_vec())
        );
    }
    for key in &rejected {
        assert_eq!(reopened.get(key.as_bytes())?, None);
    }
    incomplete = inventory(&path, &reopened)?;
    assert!(incomplete.headroom(0)? > 0);
    assert!(reopened.shutdown().failures.is_empty());
    println!(
        "PASS: recovered_accepted=4 rejected_absent=2 uncertain_later_completed=1 maintenance_drained=1 reopened_admission=1 final_credits=0"
    );
    println!(
        "retained private database; disk profile cap={CAP} output_cap={OUTPUT}; orderly reopen only, not crash/power-loss qualification"
    );
    Ok(())
}
