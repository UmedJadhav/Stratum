//! Matched durable LSM workload; baseline disables compaction only.
use std::{collections::BTreeMap, fs, path::Path, time::Instant};
use stratum_engine::{Engine, Options, Stage};
fn disk(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let mut inodes = std::collections::HashSet::new();
    fs::read_dir(path)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap())
        .filter(|m| inodes.insert((m.dev(), m.ino())))
        .map(|m| m.len())
        .sum()
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let mode = &args[1];
    let path = Path::new(&args[2]);
    assert!(!path.exists(), "measurement requires a fresh private path");
    assert!(mode == "baseline" || mode == "compact");
    let opts = Options {
        flush_entries: 8,
        ..Default::default()
    };
    let mut e = Engine::open(path, opts).unwrap();
    let mut oracle = BTreeMap::new();
    let mut logical = 0u64;
    let mut wal_output = 0u64;
    let mut flush_output = 0u64;
    let mut peak_disk = disk(path);
    let mut latencies = Vec::new();
    let mut compact_ns = 0;
    let mut flush_ns = 0;
    for n in 0..320u64 {
        let key = (n % 64).to_be_bytes();
        let value = vec![(n % 251) as u8; 128];
        let deleted = n.is_multiple_of(7);
        let start = Instant::now();
        if deleted {
            e.delete(&key).unwrap();
            oracle.remove(&key);
        } else {
            e.put(&key, &value).unwrap();
            oracle.insert(key, value.clone());
        }
        latencies.push(start.elapsed().as_nanos());
        logical += 8 + if deleted { 0 } else { 128 };
        wal_output += 36 + 8 + if deleted { 0 } else { 128 };
        peak_disk = peak_disk.max(disk(path));
        if (n + 1) % 8 == 0 {
            let start = Instant::now();
            loop {
                let stage = e.flush_step().unwrap();
                peak_disk = peak_disk.max(disk(path));
                if stage == Stage::Retired {
                    break;
                }
            }
            flush_ns += start.elapsed().as_nanos();
            flush_output += e.table_info().last().unwrap().file_bytes;
            peak_disk = peak_disk.max(disk(path));
            if mode == "compact" && (n + 1) % 32 == 0 {
                let selected = e.table_info().iter().map(|t| t.id).collect::<Vec<_>>();
                let start = Instant::now();
                e.compact_selected_observed(&selected, |_| {
                    peak_disk = peak_disk.max(disk(path));
                })
                .unwrap();
                compact_ns += start.elapsed().as_nanos();
                peak_disk = peak_disk.max(disk(path));
                e.cleanup().unwrap();
            }
        }
    }
    let before = e.table_read_work();
    let query_start = Instant::now();
    for n in 0..128u64 {
        assert_eq!(
            e.get(&n.to_be_bytes()).unwrap(),
            oracle.get(&n.to_be_bytes()).cloned()
        );
    }
    let query_ns = query_start.elapsed().as_nanos();
    let after = e.table_read_work();
    let stats = e.compaction_stats();
    let catalog = fs::metadata(path.join("CATALOG")).unwrap().len();
    let total_output = wal_output + flush_output + stats.output_bytes + catalog + 8;
    let live_payload: u64 = oracle.values().map(|v| 8 + v.len() as u64).sum();
    latencies.sort_unstable();
    println!(
        "mode={mode} logical_mutation_bytes={logical} wal_output_bytes={wal_output} flush_output_bytes={flush_output} catalog_bytes={catalog} all_output_bytes={total_output} waf={:.6}",
        total_output as f64 / logical as f64
    );
    println!(
        "live_payload_bytes={live_payload} installed_tables={} final_disk_bytes={} peak_observed_disk_bytes={peak_disk} space_amp={:.6} peak_space_amp={:.6}",
        e.table_info().len(),
        disk(path),
        disk(path) as f64 / live_payload as f64,
        peak_disk as f64 / live_payload as f64
    );
    println!(
        "mutation_ns_p50={} p95={} p99={} flush_ns={flush_ns} compact_ns={compact_ns} query_ns={query_ns} query_count=128 query_data_bytes={} query_blocks={} blocks_per_get={:.6}",
        latencies[160],
        latencies[304],
        latencies[316],
        after.bytes - before.bytes,
        after.blocks - before.blocks,
        (after.blocks - before.blocks) as f64 / 128.0
    );
    println!("compaction={stats:?}");
    println!("installed={:?}", e.table_info());
    drop(e);
    for _ in 0..2 {
        let mut e = Engine::open(path, opts).unwrap();
        for n in 0..128u64 {
            assert_eq!(
                e.get(&n.to_be_bytes()).unwrap(),
                oracle.get(&n.to_be_bytes()).cloned()
            );
        }
    }
    println!("oracle=PASS two_reopens=PASS");
}
