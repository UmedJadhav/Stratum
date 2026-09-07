#[path = "../../stratum-bloom/examples/support/mod.rs"]
mod support;
use std::{
    fs,
    hint::black_box,
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use stratum_table::{Options, Record, Table, write_table_with_filter};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let paths = support::paths();
    let n = support::number("STRATUM_TABLE_KEYS", 10000, 100000);
    let count = support::number("STRATUM_GETS", 2048, 100000);
    let rounds = support::number("STRATUM_ROUNDS", 4, 100);
    let pressure_mib = support::number("STRATUM_PRESSURE_MIB", 32, 512);
    let mut pressure = vec![0u8; pressure_mib * 1024 * 1024];
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scratch")
        .join(format!(
            "simd-get-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
    fs::create_dir_all(&root)?;
    let path = root.join("simd.sst");
    let records: Vec<_> = (0..n)
        .map(|i| Record {
            key: (2 * i as u64).to_be_bytes().to_vec(),
            sequence: i as u64 + 1,
            value: match i % 3 {
                0 => None,
                1 => Some(vec![]),
                _ => Some(vec![0x5a; 64]),
            },
        })
        .collect();
    let t = Instant::now();
    let stats = write_table_with_filter(
        &path,
        records.iter().map(Record::as_ref),
        Options::default(),
        n as u64,
    )?;
    let write_ns = t.elapsed().as_nanos();
    let t = Instant::now();
    let mut table = Table::open(&path, Options::default())?;
    let open_ns = t.elapsed().as_nanos();
    println!(
        "get benchmark file={} n={n} file_bytes={} filter_bytes={} queries={count} rounds={rounds} write_sync_ns={write_ns} eager_open_ns={open_ns} hash_included=true pressure_bytes={} batch=256 pressure_outside_timer=true page_cache=warm physical_io=unmeasured",
        path.display(),
        stats.file_bytes,
        table.filter_bytes(),
        pressure.len()
    );
    for hit_percent in [0, 50, 100] {
        let mut state = 424242u64;
        let queries: Vec<_> = (0..count)
            .map(|i| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let index = state as usize % n;
                let hit = i % 100 < hit_percent;
                (
                    (2 * index as u64 + u64::from(!hit)).to_be_bytes(),
                    if hit {
                        Some(records[index].clone())
                    } else {
                        None
                    },
                )
            })
            .collect();
        let hits = queries.iter().filter(|(_, v)| v.is_some()).count();
        let mut reference_work = None;
        for cache in ["warm", "pressure"] {
            for round in 0..rounds {
                for step in 0..paths.len() {
                    let probe = paths[(step + round) % paths.len()];
                    for (key, expected) in &queries {
                        assert_eq!(&table.get_with_probe(key, probe)?, expected);
                    }
                    table.reset_read_work();
                    let mut results = Vec::with_capacity(count);
                    let mut ns = 0;
                    for chunk in queries.chunks(256) {
                        if cache == "pressure" {
                            support::pressure(&mut pressure);
                        }
                        let t = Instant::now();
                        for (key, _) in chunk {
                            results.push(table.get_with_probe(black_box(key), probe));
                        }
                        ns += t.elapsed().as_nanos();
                    }
                    for (result, (_, expected)) in results.into_iter().zip(&queries) {
                        assert_eq!(&result?, expected);
                    }
                    let work = table.read_work();
                    assert_eq!(*reference_work.get_or_insert(work), work);
                    println!(
                        "kind=get n={n} queries={count} hits={hits} cache={cache} round={round} backend={:?} elapsed_ns={ns} blocks={} bytes={} errors=0",
                        probe.kind(),
                        work.blocks,
                        work.bytes
                    );
                }
            }
        }
    }
    Ok(())
}
