#![forbid(unsafe_code)]
use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Instant,
};
use stratum_queue::{Layout, Queue, baseline::MutexQueue};
trait Transfer<T>: Send + Sync {
    fn push(&self, v: T) -> Result<(), T>;
    fn pop(&self) -> Option<T>;
}
impl<T: Send> Transfer<T> for Queue<T> {
    fn push(&self, v: T) -> Result<(), T> {
        self.try_push(v)
    }
    fn pop(&self) -> Option<T> {
        self.try_pop()
    }
}
impl<T: Send> Transfer<T> for MutexQueue<T> {
    fn push(&self, v: T) -> Result<(), T> {
        self.try_push(v)
    }
    fn pop(&self) -> Option<T> {
        self.try_pop()
    }
}
struct Item {
    id: usize,
    drops: Arc<Vec<AtomicUsize>>,
}
impl Drop for Item {
    fn drop(&mut self) {
        assert_eq!(self.drops[self.id].fetch_add(1, Ordering::Relaxed), 0);
    }
}
fn ledger(q: Arc<dyn Transfer<Item>>) {
    const P: usize = 4;
    const EACH: usize = 5000;
    let drops = Arc::new(
        (0..P * EACH)
            .map(|_| AtomicUsize::new(0))
            .collect::<Vec<_>>(),
    );
    let done = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Barrier::new(9));
    let consumers: Vec<_> = (0..4)
        .map(|_| {
            let q = q.clone();
            let done = done.clone();
            let gate = gate.clone();
            std::thread::spawn(move || {
                let mut ids = Vec::new();
                gate.wait();
                while !done.load(Ordering::Acquire) {
                    if let Some(v) = q.pop() {
                        ids.push(v.id)
                    } else {
                        std::thread::yield_now()
                    }
                }
                ids
            })
        })
        .collect();
    let producers: Vec<_> = (0..P)
        .map(|p| {
            let q = q.clone();
            let d = drops.clone();
            let gate = gate.clone();
            std::thread::spawn(move || {
                let mut rejected = Vec::new();
                gate.wait();
                for id in p * EACH..(p + 1) * EACH {
                    if let Err(v) = q.push(Item {
                        id,
                        drops: d.clone(),
                    }) {
                        rejected.push(v.id)
                    }
                }
                rejected
            })
        })
        .collect();
    gate.wait();
    let mut rejected = Vec::new();
    for p in producers {
        rejected.extend(p.join().unwrap());
    }
    done.store(true, Ordering::Release);
    let mut consumed = Vec::new();
    for c in consumers {
        consumed.extend(c.join().unwrap());
    }
    let mut remaining = Vec::new();
    while let Some(v) = q.pop() {
        remaining.push(v.id);
    }
    let mut all = rejected.clone();
    all.extend(&consumed);
    all.extend(&remaining);
    all.sort_unstable();
    assert_eq!(all, (0..P * EACH).collect::<Vec<_>>());
    drop(q);
    assert!(drops.iter().all(|d| d.load(Ordering::Relaxed) == 1));
    println!(
        "produced={} rejected={} consumed={} remaining={} accepted={} drops={} unique_partition=PASS",
        P * EACH,
        rejected.len(),
        consumed.len(),
        remaining.len(),
        P * EACH - rejected.len(),
        drops.len()
    );
}
fn measure(label: &str, q: Arc<dyn Transfer<usize>>) {
    const EACH: usize = 20000;
    let done = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Barrier::new(5));
    let consumers: Vec<_> = (0..2)
        .map(|_| {
            let q = q.clone();
            let d = done.clone();
            let g = gate.clone();
            std::thread::spawn(move || {
                let mut ids = Vec::with_capacity(EACH * 2);
                let mut samples = Vec::with_capacity(5000);
                let mut attempts = 0;
                g.wait();
                while !d.load(Ordering::Acquire) {
                    let t = Instant::now();
                    let v = q.pop();
                    if attempts % 32 == 0 {
                        samples.push(t.elapsed().as_nanos());
                    }
                    attempts += 1;
                    if let Some(v) = v {
                        ids.push(v)
                    } else {
                        std::thread::yield_now();
                    }
                }
                (ids, samples, attempts)
            })
        })
        .collect();
    let producers: Vec<_> = (0..2)
        .map(|p| {
            let q = q.clone();
            let g = gate.clone();
            std::thread::spawn(move || {
                let mut failed = 0;
                let mut samples = Vec::with_capacity(5000);
                let mut attempts = 0;
                g.wait();
                for id in p * EACH..(p + 1) * EACH {
                    let mut value = id;
                    loop {
                        let t = Instant::now();
                        let result = q.push(value);
                        if attempts % 32 == 0 {
                            samples.push(t.elapsed().as_nanos());
                        }
                        attempts += 1;
                        match result {
                            Ok(()) => break,
                            Err(v) => {
                                value = v;
                                failed += 1;
                                std::thread::yield_now();
                            }
                        }
                    }
                }
                (failed, samples, attempts)
            })
        })
        .collect();
    let start = Instant::now();
    gate.wait();
    let mut failures = 0;
    let mut push_samples = Vec::new();
    let mut push_attempts = 0;
    for p in producers {
        let (f, s, a) = p.join().unwrap();
        failures += f;
        push_samples.extend(s);
        push_attempts += a;
    }
    done.store(true, Ordering::Release);
    let mut ids = Vec::new();
    let mut pop_samples = Vec::new();
    let mut pop_attempts = 0;
    for c in consumers {
        let (i, s, a) = c.join().unwrap();
        ids.extend(i);
        pop_samples.extend(s);
        pop_attempts += a;
    }
    while let Some(v) = q.pop() {
        ids.push(v);
    }
    let elapsed = start.elapsed();
    ids.sort_unstable();
    assert_eq!(ids, (0..EACH * 2).collect::<Vec<_>>());
    push_samples.sort_unstable();
    pop_samples.sort_unstable();
    println!(
        "layout={label} producers=2 consumers=2 capacity=256 values={} bytes={} elapsed_ns={} values_per_sec={:.0} failed_push_attempts={failures} push_attempts={push_attempts} pop_attempts={pop_attempts} push_p50_ns={} push_p99_ns={} pop_p50_ns={} pop_p99_ns={} sample_every=32 ledger=PASS",
        EACH * 2,
        EACH * 2 * std::mem::size_of::<usize>(),
        elapsed.as_nanos(),
        (EACH * 2) as f64 / elapsed.as_secs_f64(),
        push_samples[push_samples.len() / 2],
        push_samples[push_samples.len() * 99 / 100],
        pop_samples[pop_samples.len() / 2],
        pop_samples[pop_samples.len() * 99 / 100]
    );
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("bench") {
        for round in 0..5 {
            println!("round={round}");
            // Rotate order to reduce fixed-order warmup bias.
            for offset in 0..3 {
                match (round + offset) % 3 {
                    0 => measure(
                        "compact",
                        Arc::new(Queue::new(256, Layout::Compact).unwrap()),
                    ),
                    1 => measure("padded", Arc::new(Queue::new(256, Layout::Padded).unwrap())),
                    _ => measure("mutex", Arc::new(MutexQueue::new(256))),
                }
            }
        }
    } else {
        println!("layout=compact capacity=2 producers=4 consumers=4");
        ledger(Arc::new(Queue::new(2, Layout::Compact).unwrap()));
        println!("layout=padded capacity=2 producers=4 consumers=4");
        ledger(Arc::new(Queue::new(2, Layout::Padded).unwrap()));
        println!("layout=mutex capacity=2 producers=4 consumers=4");
        ledger(Arc::new(MutexQueue::new(2)));
    }
}
