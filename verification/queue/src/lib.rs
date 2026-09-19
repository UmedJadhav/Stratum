#![deny(unsafe_op_in_unsafe_fn)]
#[cfg(test)]
mod platform {
    pub(crate) use loom::cell::UnsafeCell;
    pub(crate) use loom::sync::RwLock;
    pub(crate) use loom::sync::atomic::{AtomicUsize, Ordering};
}
// Same algorithm source, including every payload access and Drop, not a toy.
#[cfg(test)]
#[path = "../../../crates/stratum-queue/src/queue.rs"]
mod queue;
#[cfg(test)]
mod tests {
    #![forbid(unsafe_code)]
    use super::queue::{Layout, Queue};
    use loom::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
    };
    fn model(f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        b.preemption_bound = Some(2);
        b.max_branches = 2000;
        // This host-only counter records completed executions; it never controls
        // modeled behavior or protects queue memory.
        let executions = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = executions.clone();
        b.check(move || {
            f();
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });
        println!(
            "completed_executions={} preemption_bound=2 max_branches=2000 max_threads=5 permutation_limit=none",
            executions.load(std::sync::atomic::Ordering::Relaxed)
        );
    }
    struct Item(usize, Arc<[AtomicUsize; 3]>);
    impl Drop for Item {
        fn drop(&mut self) {
            assert_eq!(self.1[self.0].fetch_add(1, Ordering::SeqCst), 0);
        }
    }
    #[test]
    fn two_producers_two_consumers_exact_ledger() {
        model(|| {
            let drops = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
            let q = Arc::new(Queue::new(2, Layout::Compact).unwrap());
            let p: Vec<_> = (0..2)
                .map(|id| {
                    let q = q.clone();
                    let d = drops.clone();
                    thread::spawn(move || q.try_push(Item(id, d)).err().map(|x| x.0))
                })
                .collect();
            let c: Vec<_> = (0..2)
                .map(|_| {
                    let q = q.clone();
                    thread::spawn(move || q.try_pop().map(|x| x.0))
                })
                .collect();
            let mut ids = Vec::new();
            for p in p {
                ids.extend(p.join().unwrap());
            }
            for c in c {
                ids.extend(c.join().unwrap());
            }
            while let Some(x) = q.try_pop() {
                ids.push(x.0);
            }
            ids.sort();
            assert_eq!(ids, [0, 1]);
            q.try_push(Item(2, drops.clone())).ok().unwrap();
            drop(q);
            for d in drops.iter() {
                assert_eq!(d.load(Ordering::SeqCst), 1);
            }
        });
    }
    #[test]
    fn paused_reservation_obstructs_published_successor() {
        model(|| {
            let q = Arc::new(Queue::new(2, Layout::Padded).unwrap());
            let stage = Arc::new(AtomicUsize::new(0));
            let a = q.clone();
            let s = stage.clone();
            let p = thread::spawn(move || {
                a.paused_push(7, || {
                    s.store(1, Ordering::Release);
                    while s.load(Ordering::Acquire) != 2 {
                        thread::yield_now();
                    }
                })
                .unwrap()
            });
            while stage.load(Ordering::Acquire) != 1 {
                thread::yield_now();
            }
            q.try_push(8).unwrap();
            assert_eq!(q.try_pop(), None);
            assert_eq!(q.try_push(9), Err(9));
            stage.store(2, Ordering::Release);
            p.join().unwrap();
            assert_eq!(q.try_pop(), Some(7));
            assert_eq!(q.try_pop(), Some(8));
        });
    }
    #[test]
    fn reduced_width_rollover_with_competitors() {
        model(|| {
            let q = Arc::new(Queue::small(2, 3));
            for i in 0..6 {
                q.try_push(i).unwrap();
                assert_eq!(q.try_pop(), Some(i));
            }
            let a = q.clone();
            let p = thread::spawn(move || {
                let r = a.try_push(10);
                (r, a.try_pop())
            });
            let r = q.try_push(11);
            let v = q.try_pop();
            let (r2, v2) = p.join().unwrap();
            let mut ids = Vec::new();
            ids.extend(r.err());
            ids.extend(r2.err());
            ids.extend(v);
            ids.extend(v2);
            while let Some(v) = q.try_pop() {
                ids.push(v);
            }
            ids.sort();
            assert_eq!(ids, [10, 11]);
            for i in 0..14 {
                let mut v = i;
                loop {
                    match q.try_push(v) {
                        Ok(()) => break,
                        Err(x) => v = x,
                    }
                }
                assert_eq!(q.try_pop(), Some(i));
            }
        });
    }
}
