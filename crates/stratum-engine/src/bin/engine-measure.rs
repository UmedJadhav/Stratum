//! Same acknowledged workload and per-write sync contract for WAL and engine.
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::Instant;
use stratum_engine::{Engine, Options};
use stratum_storage::Limits;
fn bytes(path: &Path) -> u64 {
    fs::read_dir(path)
        .unwrap()
        .map(|f| f.unwrap().metadata().unwrap().len())
        .sum()
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = Path::new(&args[2]);
    let limits = Limits {
        max_key_bytes: 32,
        max_value_bytes: 1024,
        max_payload_bytes: 1024 * 1024,
        max_entries: 128,
    };
    let opts = Options {
        memory: limits,
        flush_entries: 8,
        ..Options::default()
    };
    let mut oracle = BTreeMap::new();
    let mut samples = Vec::new();
    let mut errors = 0;
    let payload = vec![42; 128];
    let open = Instant::now();
    let mut baseline = if args[1] == "wal" {
        Some(stratum_wal::Engine::open_or_recover(path, limits).unwrap())
    } else {
        None
    };
    let mut lsm = if args[1] == "lsm" {
        Some(Engine::open(path, opts).unwrap())
    } else {
        None
    };
    let open_ns = open.elapsed().as_nanos();
    for n in 0..320u64 {
        let key = (n % 64).to_le_bytes();
        let value = if n % 7 == 0 {
            None
        } else {
            Some(payload.as_slice())
        };
        let start = Instant::now();
        let ok = if let Some(e) = &mut baseline {
            match value {
                Some(v) => e.put(&key, v).is_ok(),
                None => e.delete(&key).is_ok(),
            }
        } else {
            let e = lsm.as_mut().unwrap();
            match value {
                Some(v) => e.put(&key, v).is_ok(),
                None => e.delete(&key).is_ok(),
            }
        };
        samples.push(start.elapsed().as_nanos());
        if !ok {
            errors += 1;
        }
        oracle.insert(key, value.map(<[u8]>::to_vec));
    }
    let finish = Instant::now();
    if let Some(e) = &mut lsm {
        e.flush().unwrap();
    }
    let flush_ns = finish.elapsed().as_nanos();
    drop(baseline);
    drop(lsm);
    let reopen = Instant::now();
    if args[1] == "wal" {
        let e = stratum_wal::Engine::open_or_recover(path, limits).unwrap();
        let ns = reopen.elapsed().as_nanos();
        for (k, v) in oracle {
            assert_eq!(e.get(&k).unwrap(), v);
        }
        println!("reopen_ns={ns}");
    } else {
        let mut e = Engine::open(path, opts).unwrap();
        let ns = reopen.elapsed().as_nanos();
        for (k, v) in oracle {
            assert_eq!(e.get(&k).unwrap(), v);
        }
        println!("reopen_ns={ns}");
    }
    samples.sort_unstable();
    println!(
        "mode={} operations=320 errors={errors} seed=sequential_mod64 payload=128 flush_entries=8 open_ns={open_ns} final_flush_ns={flush_ns} sum_ns={} p50_ns={} p95_ns={} p99_ns={} final_disk_bytes={}",
        args[1],
        samples.iter().sum::<u128>(),
        samples[160],
        samples[304],
        samples[316],
        bytes(path)
    );
    let files: Vec<_> = fs::read_dir(path).unwrap().map(|f| f.unwrap()).collect();
    println!(
        "files={} ssts={} catalog_bytes={} all_output_bytes_including_retired_wals={}",
        files.len(),
        files
            .iter()
            .filter(|f| f.path().extension().is_some_and(|e| e == "sst"))
            .count(),
        fs::metadata(path.join("CATALOG")).map_or(0, |m| m.len()),
        if args[1] == "lsm" {
            bytes(path)
                + (0..320u64)
                    .map(|n| 44 + if n % 7 == 0 { 0 } else { 128 })
                    .sum::<u64>()
        } else {
            bytes(path)
        }
    );
}
