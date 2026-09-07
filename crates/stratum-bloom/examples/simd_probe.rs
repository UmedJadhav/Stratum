mod support;
use std::{hint::black_box, time::Instant};
use stratum_bloom::{Filter, hash};
fn key(i: u64, absent: bool) -> [u8; 9] {
    let mut key = [0; 9];
    key[0] = u8::from(absent);
    key[1..].copy_from_slice(&i.to_le_bytes());
    key
}
fn main() {
    let paths = support::paths();
    let count = support::number("STRATUM_PROBES", 32768, 1_000_000);
    let rounds = support::number("STRATUM_ROUNDS", 4, 100);
    let pressure_mib = support::number("STRATUM_PRESSURE_MIB", 32, 512);
    let mut pressure = vec![0u8; pressure_mib * 1024 * 1024];
    println!(
        "probe benchmark seed=424242 hash=v1 queries={count} rounds={rounds} pressure_bytes={} batch=4096 pressure_outside_timer=true",
        pressure.len()
    );
    for n in [
        10000,
        support::number("STRATUM_LARGE_KEYS", 1_000_000, 11_000_000),
    ] {
        let mut f = Filter::new(n as u64).unwrap();
        for i in 0..n {
            f.insert(&key(i as u64, false));
        }
        for hit_percent in [0, 50, 100] {
            let mut state = 424242u64;
            let queries: Vec<_> = (0..count)
                .map(|i| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    key(state % n as u64, i % 100 >= hit_percent)
                })
                .collect();
            let hashes: Vec<_> = queries.iter().map(|k| hash(k)).collect();
            let expected: Vec<_> = hashes.iter().map(|&h| f.contains_hash(h)).collect();
            let hits = (0..count).filter(|i| i % 100 < hit_percent).count();
            for hashed in [false, true] {
                for cache in ["warm", "pressure"] {
                    for round in 0..rounds {
                        for step in 0..paths.len() {
                            let p = paths[(step + round) % paths.len()];
                            // Warm every queried block before each mode. Pressure
                            // then perturbs CPU caches, never drops OS page cache.
                            for &h in &hashes {
                                black_box(f.contains_hash_with(black_box(h), p));
                            }
                            let mut results = vec![false; count];
                            let mut ns = 0;
                            for start in (0..count).step_by(4096) {
                                if cache == "pressure" {
                                    support::pressure(&mut pressure);
                                }
                                let end = (start + 4096).min(count);
                                let t = Instant::now();
                                for i in start..end {
                                    results[i] = if hashed {
                                        f.contains_with(black_box(&queries[i]), p)
                                    } else {
                                        f.contains_hash_with(black_box(hashes[i]), p)
                                    };
                                }
                                ns += t.elapsed().as_nanos();
                            }
                            assert_eq!(results, expected);
                            let positives = results.iter().filter(|&&v| v).count();
                            println!(
                                "kind=probe n={n} payload={} queries={count} hits={hits} positives={positives} false_positives={} hash_included={hashed} cache={cache} round={round} backend={:?} elapsed_ns={ns} errors=0",
                                f.block_count() * 32,
                                positives - hits,
                                p.kind()
                            );
                        }
                    }
                }
            }
        }
    }
}
