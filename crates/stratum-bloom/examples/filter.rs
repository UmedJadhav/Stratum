use std::{hint::black_box, time::Instant};
use stratum_bloom::{Filter, hash};
fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
fn main() {
    for seed in [1, 424242, 3735928559u64] {
        let mut state = seed;
        // Prefixes prove disjointness independently of pseudorandom collisions.
        let keys: Vec<_> = (0..10000)
            .map(|_| {
                let mut k = vec![0];
                k.extend_from_slice(&random(&mut state).to_le_bytes());
                k
            })
            .collect();
        let queries: Vec<_> = (0..200000)
            .map(|_| {
                let mut k = vec![1];
                k.extend_from_slice(&random(&mut state).to_le_bytes());
                k
            })
            .collect();
        let mut f = Filter::new(keys.len() as u64).unwrap();
        for key in &keys {
            f.insert(key);
        }
        assert!(keys.iter().all(|k| f.contains(k)));
        let t = Instant::now();
        let hashes: Vec<_> = queries.iter().map(|k| hash(black_box(k))).collect();
        let hash_ns = t.elapsed().as_nanos();
        let t = Instant::now();
        let positives = hashes
            .iter()
            .filter(|&&h| f.contains_hash(black_box(h)))
            .count();
        let probe_ns = t.elapsed().as_nanos();
        let t = Instant::now();
        let combined = queries.iter().filter(|k| f.contains(black_box(k))).count();
        let combined_ns = t.elapsed().as_nanos();
        assert_eq!(positives, combined);
        println!(
            "seed={seed} inserted={} blocks={} payload_bytes={} absent={} false_positives={positives} fpr={:.6} hash_ns={hash_ns} probe_ns={probe_ns} hash_probe_ns={combined_ns}",
            keys.len(),
            f.block_count(),
            f.block_count() * 32,
            queries.len(),
            positives as f64 / queries.len() as f64
        );
    }
}
