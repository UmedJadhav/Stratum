//! Equivalent all-version BTreeMap baseline; no external production dependencies.
#![forbid(unsafe_code)]
use std::{
    cmp::Reverse,
    collections::BTreeMap,
    hint::black_box,
    sync::{Arc, Barrier, Mutex},
    thread,
    time::Instant,
};
use stratum_skiplist::{Error, Limits, SkipList, deterministic_height};
type Versions = BTreeMap<(Vec<u8>, Reverse<u64>), Option<Vec<u8>>>;
struct Tree {
    versions: Versions,
    bytes: usize,
}
enum Store {
    Skip(SkipList),
    Tree(Mutex<Tree>),
}
impl Store {
    fn insert(&self, key: &[u8], sequence: u64, value: Option<&[u8]>) -> Result<(), Error> {
        match self {
            Self::Skip(s) => s.insert(key, sequence, value),
            Self::Tree(lock) => {
                let limits = Limits::default();
                if key.len() > limits.max_key {
                    return Err(Error::KeyTooLarge);
                }
                if value.map_or(0, <[u8]>::len) > limits.max_value {
                    return Err(Error::ValueTooLarge);
                }
                if sequence == 0 {
                    return Err(Error::ZeroSequence);
                }
                let charge = SkipList::node_charge(
                    key.len(),
                    value.map_or(0, <[u8]>::len),
                    deterministic_height(key, sequence),
                )?;
                let mut tree = lock.lock().unwrap();
                if charge > limits.max_bytes.saturating_sub(tree.bytes) {
                    return Err(Error::Capacity);
                }
                let internal = (key.to_vec(), Reverse(sequence));
                if tree.versions.contains_key(&internal) {
                    return Err(Error::Conflict);
                }
                tree.versions.insert(internal, value.map(<[u8]>::to_vec));
                tree.bytes += charge;
                Ok(())
            }
        }
    }
    fn get(&self, key: &[u8]) -> Option<(u64, Option<Vec<u8>>)> {
        match self {
            Self::Skip(s) => s
                .get(key)
                .unwrap()
                .map(|r| (r.sequence, r.value.map(<[u8]>::to_vec))),
            Self::Tree(lock) => lock
                .lock()
                .unwrap()
                .versions
                .range((key.to_vec(), Reverse(u64::MAX))..)
                .next()
                .and_then(|((k, Reverse(seq)), value)| (k == key).then(|| (*seq, value.clone()))),
        }
    }
    fn usage(&self) -> (usize, usize, usize) {
        match self {
            Self::Skip(s) => (
                s.reserved_bytes(),
                s.statistics().allocated(),
                s.statistics().retries(),
            ),
            Self::Tree(t) => {
                let t = t.lock().unwrap();
                (t.bytes, t.versions.len(), 0)
            }
        }
    }
}
struct Job {
    key: [u8; 8],
    seq: u64,
    value: Option<[u8; 64]>,
}
fn quantile(v: &[u128], pct: usize) -> u128 {
    v[(v.len() - 1) * pct / 100]
}
fn measure(mode: &str, workload: &str, n: usize) {
    let workers = 4;
    let jobs: Vec<_> = (1..=workers * n)
        .map(|index| (index - 1) % n * workers + (index - 1) / n + 1)
        .map(|seq| Job {
            key: if workload == "hot" { 0_u64 } else { seq as u64 }.to_be_bytes(),
            seq: seq as u64,
            value: (seq % 7 != 0).then_some([seq as u8; 64]),
        })
        .collect();
    let oracle: BTreeMap<_, _> = jobs
        .iter()
        .map(|j| (j.key.to_vec(), (j.seq, j.value.map(|v| v.to_vec()))))
        .collect();
    // Warm the same implementation; exclude setup/oracle from measured work.
    let create = || {
        if mode == "skip" {
            Store::Skip(SkipList::new(Limits::default()))
        } else {
            Store::Tree(Mutex::new(Tree {
                versions: BTreeMap::new(),
                bytes: 0,
            }))
        }
    };
    let warm = create();
    for j in jobs.iter().take(64) {
        warm.insert(&j.key, j.seq, j.value.as_ref().map(<[u8; 64]>::as_slice))
            .unwrap();
        black_box(warm.get(&j.key));
    }
    drop(warm);
    let store = Arc::new(create());
    let gate = Arc::new(Barrier::new(workers + 1));
    let ready = Arc::new(Barrier::new(workers + 1));
    let (elapsed, mut writes, mut reads, errors) = thread::scope(|scope| {
        let joins: Vec<_> = jobs
            .chunks(n)
            .map(|chunk| {
                let store = store.clone();
                let gate = gate.clone();
                let ready = ready.clone();
                scope.spawn(move || {
                    let mut writes = Vec::with_capacity(n);
                    let mut reads = Vec::with_capacity(n.div_ceil(4));
                    let mut errors = 0;
                    ready.wait();
                    gate.wait();
                    for (i, job) in chunk.iter().enumerate() {
                        let start = Instant::now();
                        let result = store.insert(
                            &job.key,
                            job.seq,
                            job.value.as_ref().map(<[u8; 64]>::as_slice),
                        );
                        writes.push(start.elapsed().as_nanos());
                        errors += usize::from(result.is_err());
                        if i % 4 == 0 {
                            let start = Instant::now();
                            let result = black_box(store.get(&job.key));
                            reads.push(start.elapsed().as_nanos());
                            assert!(result.unwrap().0 >= job.seq);
                        }
                    }
                    (writes, reads, errors)
                })
            })
            .collect();
        ready.wait();
        let start = Instant::now();
        gate.wait();
        let mut writes = Vec::new();
        let mut reads = Vec::new();
        let mut errors = 0;
        for join in joins {
            let (w, r, e) = join.join().unwrap();
            writes.extend(w);
            reads.extend(r);
            errors += e;
        }
        (start.elapsed(), writes, reads, errors)
    });
    for (key, expected) in oracle {
        assert_eq!(store.get(&key).unwrap(), expected);
    }
    assert_eq!(errors, 0);
    writes.sort_unstable();
    reads.sort_unstable();
    let (bytes, nodes, retries) = store.usage();
    println!(
        "mode={mode} workload={workload} workers={workers} writes={} reads={} errors={errors} elapsed_ns={} write_p50_ns={} write_p95_ns={} write_p99_ns={} read_p50_ns={} read_p95_ns={} read_p99_ns={} charged_bytes={bytes} retained_versions={nodes} cas_retries={retries} input_key_bytes={} input_value_bytes={} fixed_skip_charge={}",
        writes.len(),
        reads.len(),
        elapsed.as_nanos(),
        quantile(&writes, 50),
        quantile(&writes, 95),
        quantile(&writes, 99),
        quantile(&reads, 50),
        quantile(&reads, 95),
        quantile(&reads, 99),
        jobs.len() * 8,
        jobs.iter().filter(|j| j.value.is_some()).count() * 64,
        SkipList::base_charge()
    );
}
fn trace() {
    let t = SkipList::new(Limits::default());
    for (seq, value, height) in [
        (1, Some(b"1".as_slice()), 12),
        (2, Some(b"2".as_slice()), 1),
        (3, None, 1),
        (4, Some(b"3".as_slice()), 2),
    ] {
        t.insert_with_height(b"a", seq, value, height).unwrap();
        println!(
            "insert a seq={seq} height={height} value={value:?}; latest={:?}; reserved_bytes={}",
            t.get(b"a").unwrap(),
            t.reserved_bytes()
        );
    }
    let frozen = t.freeze();
    for r in frozen.iter() {
        println!("frozen {r:?}");
    }
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("measure") => {
            let mode = args.get(2).map(String::as_str).unwrap_or("skip");
            let workload = args.get(3).map(String::as_str).unwrap_or("distinct");
            assert!(["skip", "tree"].contains(&mode));
            assert!(["distinct", "hot"].contains(&workload));
            measure(mode, workload, 2000);
        }
        _ => trace(),
    }
}
