//! Human-readable ownership trace over a fresh private database.
use std::{
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use stratum_background::{Background, Error, Options};
fn main() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "background-demo-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut options = Options::default();
    options.engine.flush_entries = 2;
    options.engine.table.max_index_bytes = 4096;
    let mut db = Background::open(&path, options).unwrap();
    db.observe(Arc::new(|event, id| {
        println!(
            "{:?} file={} wal={:?} seq={}..{} event={event:?}",
            id.kind, id.file_id, id.wal_id, id.sequences.first, id.sequences.last
        )
    }));
    for n in 0..8u8 {
        loop {
            match db.put(b"current", &[n]) {
                Ok(sequence) => {
                    println!("durable ACK sequence={sequence} value={n}");
                    break;
                }
                Err(Error::Backpressure) => {
                    println!("bounded overload: drain outstanding ownership");
                    db.drain();
                    assert!(db.take_failures().is_empty());
                }
                Err(e) => panic!("{e}"),
            }
        }
    }
    db.drain();
    db.flush().unwrap();
    db.drain();
    assert!(db.take_failures().is_empty());
    let inputs: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
    db.compact(&inputs).unwrap();
    println!(
        "owned GET during compaction: {:?}",
        db.get(b"current").unwrap()
    );
    let report = db.shutdown();
    assert!(report.failures.is_empty());
    println!("joined shutdown: {report:?}");
    let mut recovered = stratum_engine::Engine::open(&path, options.engine).unwrap();
    println!(
        "restart GET: {:?}, sequence={}",
        recovered.get(b"current").unwrap(),
        recovered.last_sequence()
    );
    println!("database retained at {}", path.display());
}
