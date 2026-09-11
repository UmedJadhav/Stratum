//! Heap work for the same N records at increasing K; oracle is independent sort.
use std::time::Instant;
use stratum_compaction::{Merge, Record, Tombstones};
fn main() {
    for k in [2, 4, 8, 16, 32, 64] {
        let mut inputs = vec![Vec::new(); k];
        for n in 0..8192u64 {
            let key = (n / k as u64).to_be_bytes().to_vec();
            inputs[n as usize % k].push(Record {
                sequence: n + 1,
                key,
                value: Some(vec![42; 32]),
            });
        }
        for input in &mut inputs {
            input.sort_by(|a, b| a.key.cmp(&b.key).then(b.sequence.cmp(&a.sequence)));
            input.dedup_by(|a, b| a.key == b.key);
        }
        let mut oracle = inputs.concat();
        oracle.sort_by(|a, b| a.key.cmp(&b.key).then(b.sequence.cmp(&a.sequence)));
        oracle.dedup_by(|a, b| a.key == b.key);
        let start = Instant::now();
        let mut merge = Merge::new(
            inputs
                .into_iter()
                .map(|v| v.into_iter().map(Ok::<_, ()>))
                .collect(),
            Tombstones::Keep,
        )
        .unwrap();
        for expected in &oracle {
            assert_eq!(&merge.next().unwrap().unwrap(), expected);
        }
        assert!(merge.next().is_none());
        println!(
            "k={k} elapsed_ns={} stats={:?}",
            start.elapsed().as_nanos(),
            merge.stats()
        );
    }
}
