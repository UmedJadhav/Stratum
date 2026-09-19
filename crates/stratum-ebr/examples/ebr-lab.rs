#![forbid(unsafe_code)]
use std::{
    hint::black_box,
    sync::{
        Arc, Barrier, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};
use stratum_ebr::Collector;
struct Item {
    id: usize,
    drops: Arc<AtomicUsize>,
}
impl Drop for Item {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::Relaxed);
    }
}
fn item(id: usize, d: &Arc<AtomicUsize>) -> Item {
    Item {
        id,
        drops: d.clone(),
    }
}
fn demo() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut c = Collector::new(2, 1, Some(item(0, &drops))).unwrap();
    {
        let mut p = c.register().unwrap();
        let g = p.pin().unwrap();
        let old = g.load().unwrap();
        assert!(c.replace(Some(item(1, &drops))).is_ok());
        assert!(c.advance());
        assert!(c.replace(None).is_ok());
        for _ in 0..10 {
            assert!(!c.advance());
        }
        println!(
            "paused reader sees id={} drops={} stats={:?}",
            old.id,
            drops.load(Ordering::Relaxed),
            c.stats()
        );
        assert_eq!(drops.load(Ordering::Relaxed), 0);
    }
    assert!(c.advance());
    assert!(c.advance());
    println!(
        "after unpin drops={} stats={:?}",
        drops.load(Ordering::Relaxed),
        c.stats()
    );
    c.shutdown().unwrap();
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}
const N: usize = 10000;
fn bench(ebr: bool, round: usize) {
    let drops = Arc::new(AtomicUsize::new(0));
    let domain = ebr.then(|| Collector::new(2, 32, Some(item(0, &drops))).unwrap());
    let baseline = (!ebr).then(|| RwLock::new(Arc::new(item(0, &drops))));
    let barrier = Barrier::new(4);
    let mut samples = Vec::with_capacity(N / 8);
    let mut checksum = 0usize;
    let elapsed = std::thread::scope(|s| {
        let mut readers = Vec::new();
        for _ in 0..2 {
            readers.push(s.spawn(|| {
                let mut participant = domain.as_ref().map(|c| c.register().unwrap());
                let mut times = Vec::with_capacity(N / 16);
                let mut sum = 0usize;
                barrier.wait();
                for i in 0..N {
                    let start = Instant::now();
                    if let Some(p) = &mut participant {
                        let g = p.pin().unwrap();
                        let v = g.load().unwrap();
                        assert!(v.id <= N);
                        sum = sum.wrapping_add(black_box(v.id));
                    } else {
                        let v = baseline.as_ref().unwrap().read().unwrap().clone();
                        assert!(v.id <= N);
                        sum = sum.wrapping_add(black_box(v.id));
                    }
                    let ns = start.elapsed().as_nanos();
                    if i % 16 == 0 {
                        times.push(ns);
                    }
                }
                (times, sum)
            }));
        }
        let writer = s.spawn(|| {
            barrier.wait();
            for id in 1..=N {
                if let Some(c) = &domain {
                    let mut v = Some(item(id, &drops));
                    while let Err(retry) = c.replace(v) {
                        v = retry;
                        c.advance();
                        std::thread::yield_now();
                    }
                    if id % 32 == 0 {
                        c.advance();
                        c.advance();
                    }
                } else {
                    *baseline.as_ref().unwrap().write().unwrap() = Arc::new(item(id, &drops));
                }
            }
        });
        let start = Instant::now();
        barrier.wait();
        writer.join().unwrap();
        for r in readers {
            let (v, sum) = r.join().unwrap();
            samples.extend(v);
            checksum = checksum.wrapping_add(sum);
        }
        start.elapsed()
    });
    let (peak, retained, pressure) = domain.as_ref().map_or((0, 0, 0), |c| {
        let s = c.stats();
        (s.peak_retained_nodes, s.retained_bytes, s.backpressure)
    });
    let peak = if ebr {
        peak.to_string()
    } else {
        "not_instrumented".into()
    };
    let retained = if ebr {
        retained.to_string()
    } else {
        "not_instrumented".into()
    };
    drop(domain);
    drop(baseline);
    assert_eq!(drops.load(Ordering::Relaxed), N + 1);
    samples.sort_unstable();
    println!(
        "round={round} variant={} readers=2 writes={N} reads={} elapsed_ns={} operations_per_second={:.0} read_p50_ns={} read_p99_ns={} peak_retired_nodes={peak} retained_bytes_before_drop={retained} backpressure={pressure} destructors={} checksum={checksum}",
        if ebr { "ebr" } else { "arc_rwlock" },
        2 * N,
        elapsed.as_nanos(),
        (3 * N) as f64 / elapsed.as_secs_f64(),
        samples[samples.len() / 2],
        samples[samples.len() * 99 / 100],
        drops.load(Ordering::Relaxed)
    );
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("bench") {
        for round in 0..5 {
            bench(round % 2 == 0, round);
            bench(round % 2 != 0, round);
        }
    } else {
        demo();
    }
}
