//! Child process for external ACK-ledger/process-kill qualification.
use std::{
    io::{self, Write},
    path::Path,
    sync::Arc,
    thread,
};
use stratum_background::{Background, Event, Kind, Options};
fn options() -> Options {
    let mut o = Options::default();
    o.engine.flush_entries = 64;
    o.engine.table.max_index_bytes = 4096;
    o
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn ack(db: &mut Background, key: &[u8], value: Option<&[u8]>) {
    let seq = match value {
        Some(v) => db.put(key, v),
        None => db.delete(key),
    }
    .unwrap();
    println!(
        "ACK {seq} {} {}",
        hex(key),
        value.map_or_else(|| "-".into(), |v| format!("+{}", hex(v)))
    );
    io::stdout().flush().unwrap();
}
fn run(path: &Path, kind: Kind, target: &str) {
    let mut db = Background::open(path, options()).unwrap();
    ack(&mut db, b"alpha", Some(b"old"));
    ack(&mut db, b"remove", Some(b"stale"));
    ack(&mut db, b"empty", Some(b""));
    db.flush().unwrap();
    db.drain();
    assert!(db.take_failures().is_empty());
    ack(&mut db, b"alpha", Some(b"new"));
    ack(&mut db, b"remove", None);
    ack(&mut db, b"fresh", Some(b"six"));
    if kind == Kind::Compaction {
        db.flush().unwrap();
        db.drain();
        assert!(db.take_failures().is_empty());
    }
    let target = target.to_owned();
    db.observe(Arc::new(move |event, identity| {
        if identity.kind == kind && format!("{event:?}") == target {
            println!("HIT {kind:?} {event:?}");
            io::stdout().flush().unwrap();
            loop {
                thread::park();
            }
        }
    }));
    match kind {
        Kind::Flush => {
            db.flush().unwrap();
        }
        Kind::Compaction => {
            let ids: Vec<_> = db.table_info().iter().map(|t| t.id).collect();
            db.compact(&ids).unwrap();
        }
    }
    db.drain();
    panic!("target event not observed");
}
fn verify(path: &Path) {
    let mut db = stratum_engine::Engine::open(path, options().engine).unwrap();
    for key in [b"alpha".as_slice(), b"remove", b"empty", b"fresh"] {
        let value = db.get(key).unwrap();
        println!(
            "VALUE {} {}",
            hex(key),
            value
                .as_deref()
                .map_or_else(|| "-".into(), |v| format!("+{}", hex(v)))
        );
    }
    println!("SEQUENCE {}", db.last_sequence());
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let path = Path::new(&args[2]);
    match args[1].as_str() {
        "verify" => verify(path),
        "flush" => run(path, Kind::Flush, &args[3]),
        "compact" => run(path, Kind::Compaction, &args[3]),
        _ => panic!("usage: bg-crash flush|compact|verify path [event]"),
    }
}
// Keep event names type-checked against the production protocol.
const _: Event = Event::WalRetired;
