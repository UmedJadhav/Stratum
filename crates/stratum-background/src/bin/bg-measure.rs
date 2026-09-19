//! Matched scheduler comparison: identical prepared work, sync versus workers.
use std::{collections::BTreeMap, path::Path, time::Instant};
use stratum_background::{Background, Error, Options, Stats, Usage};
use stratum_engine::background::Owner;
enum Database {
    Sync(Box<Owner>),
    Background(Box<Background>),
}
impl Database {
    fn drain(&mut self) {
        if let Self::Background(db) = self {
            db.drain();
            assert!(db.take_failures().is_empty());
        }
    }
    fn maintenance(&mut self) {
        self.drain();
        match self {
            Self::Sync(db) => {
                if let Some(work) = db.prepare_flush(None, None).unwrap() {
                    db.install(work.execute()).unwrap();
                }
                let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
                if let Some(work) = db.prepare_compaction(&ids, None, None).unwrap() {
                    db.install(work.execute()).unwrap();
                }
            }
            Self::Background(db) => {
                db.flush().unwrap();
                db.drain();
                assert!(db.take_failures().is_empty());
                let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
                db.compact(&ids).unwrap();
            }
        }
    }
    fn mutate(&mut self, key: &[u8], value: Option<&[u8]>) -> u64 {
        match self {
            Self::Sync(db) => db.mutate(key, value).unwrap(),
            Self::Background(db) => loop {
                let result = match value {
                    Some(v) => db.put(key, v),
                    None => db.delete(key),
                };
                match result {
                    Ok(seq) => return seq,
                    Err(Error::Backpressure) => {
                        db.drain();
                        assert!(db.take_failures().is_empty());
                    }
                    Err(e) => panic!("{e}"),
                }
            },
        }
    }
    fn usage(&self) -> Usage {
        match self {
            Self::Sync(db) => db.usage(),
            Self::Background(db) => db.usage(),
        }
    }
    fn stats(&self) -> Stats {
        match self {
            Self::Sync(db) => db.stats(),
            Self::Background(db) => db.stats(),
        }
    }
    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        match self {
            Self::Sync(db) => db.get(key).unwrap(),
            Self::Background(db) => db.get(key).unwrap(),
        }
    }
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let mode = &args[1];
    let path = Path::new(&args[2]);
    let mut options = Options::default();
    options.engine.flush_entries = 32;
    options.engine.memory.max_entries = 64;
    options.engine.memory.max_payload_bytes = 64 * 1024;
    options.engine.table.max_index_bytes = 8192;
    options.engine.max_total_index_bytes = 64 * 1024;
    let mut db = match mode.as_str() {
        "sync" => Database::Sync(Box::new(Owner::open(path, options.engine).unwrap())),
        "background" => Database::Background(Box::new(Background::open(path, options).unwrap())),
        _ => panic!("sync|background path"),
    };
    let mut oracle = BTreeMap::new();
    let mut latency = Vec::with_capacity(192);
    let mut peak_payload = 0;
    let mut peak_index = 0;
    let mut peak_pending = 0;
    let start = Instant::now();
    for n in 0..192u64 {
        let key = (n % 23).to_le_bytes();
        let value = if n % 7 == 0 {
            None
        } else {
            Some(vec![(n % 251) as u8; 256])
        };
        let before = Instant::now();
        if n > 0 && n % 16 == 0 {
            db.maintenance();
        }
        assert_eq!(db.mutate(&key, value.as_deref()), n + 1);
        latency.push(before.elapsed().as_nanos() as u64);
        oracle.insert(key.to_vec(), value);
        let used = db.usage();
        peak_payload = peak_payload.max(used.active_payload_bytes + used.immutable_payload_bytes);
        peak_index = peak_index.max(used.charged_index_bytes);
        peak_pending = peak_pending.max(used.pending);
    }
    db.maintenance();
    db.drain();
    let elapsed = start.elapsed().as_nanos();
    let stats = db.stats();
    peak_payload = peak_payload.max(stats.peak_payload_bytes);
    peak_index = peak_index.max(stats.peak_index_charge);
    peak_pending = peak_pending.max(stats.peak_pending);
    assert_eq!(stats.installed, 24);
    assert_eq!(stats.failed, 0);
    for (key, value) in &oracle {
        assert_eq!(&db.get(key), value);
    }
    drop(db);
    for _ in 0..2 {
        let mut reopened = stratum_engine::Engine::open(path, options.engine).unwrap();
        assert_eq!(reopened.last_sequence(), 192);
        for (key, value) in &oracle {
            assert_eq!(&reopened.get(key).unwrap(), value);
        }
    }
    let samples = latency.clone();
    latency.sort_unstable();
    println!(
        "{{\"mode\":\"{mode}\",\"operations\":192,\"cycles\":12,\"elapsed_ns\":{elapsed},\"p50_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"output_bytes\":{},\"input_records\":{},\"output_records\":{},\"peak_payload_bytes\":{peak_payload},\"peak_index_charge\":{peak_index},\"peak_pending\":{peak_pending},\"latency_ns\":{samples:?},\"final\":{{{}}}}}",
        latency[96],
        latency[182],
        latency[190],
        stats.output_bytes,
        stats.input_records,
        stats.output_records,
        oracle
            .iter()
            .map(|(k, v)| format!(
                "\"{}\":\"{}\"",
                hex(k),
                v.as_ref()
                    .map_or_else(|| "-".into(), |v| format!("+{}", hex(v)))
            ))
            .collect::<Vec<_>>()
            .join(",")
    );
}
