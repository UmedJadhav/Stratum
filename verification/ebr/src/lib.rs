#![deny(unsafe_op_in_unsafe_fn)]
#[cfg(test)]
mod platform {
    pub(crate) use loom::cell::{ConstPtr, UnsafeCell};
    pub(crate) use loom::sync::Mutex;
    pub(crate) use loom::sync::atomic::{AtomicPtr, Ordering};
}
#[cfg(test)]
#[path = "../../../crates/stratum-ebr/src/ebr.rs"]
mod ebr;
#[cfg(test)]
mod tests {
    #![forbid(unsafe_code)]
    use super::ebr::{Collector, Error};
    use loom::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        thread,
    };
    fn model(f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        b.preemption_bound = Some(2);
        b.max_branches = 3000;
        let executions = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = executions.clone();
        b.check(move || {
            f();
            count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });
        println!(
            "completed_executions={} preemption_bound=2 max_branches=3000 max_threads=5 permutation_limit=none",
            executions.load(std::sync::atomic::Ordering::Relaxed)
        );
    }
    struct Item {
        id: usize,
        drops: Arc<Vec<AtomicUsize>>,
    }
    impl Drop for Item {
        fn drop(&mut self) {
            assert_eq!(self.drops[self.id].fetch_add(1, Ordering::SeqCst), 0);
        }
    }
    fn item(id: usize, d: &Arc<Vec<AtomicUsize>>) -> Item {
        Item {
            id,
            drops: d.clone(),
        }
    }
    fn counters(n: usize) -> Arc<Vec<AtomicUsize>> {
        Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect())
    }
    fn exact(d: &Arc<Vec<AtomicUsize>>) {
        for v in d.iter() {
            assert_eq!(v.load(Ordering::SeqCst), 1);
        }
    }
    #[test]
    fn paused_reader_two_bags_exit_and_slot_reuse() {
        model(|| {
            let d = counters(4);
            let c = Arc::new(Collector::new(2, 1, Some(item(0, &d))).unwrap());
            let (loaded_tx, loaded_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            let a = c.clone();
            let reader = thread::spawn(move || {
                let mut p = a.register().unwrap();
                let g = p.pin().unwrap();
                let v = g.load().unwrap();
                loaded_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
                assert_eq!(v.id, 0);
                assert_eq!(v.drops[0].load(Ordering::SeqCst), 0);
            });
            loaded_rx.recv().unwrap();
            let a = c.clone();
            let dc = d.clone();
            thread::spawn(move || {
                let _writer = a.register().unwrap();
                assert!(a.replace(Some(item(1, &dc))).is_ok());
                assert!(a.advance());
                assert!(a.replace(None).is_ok());
                assert!(a.replace(Some(item(2, &dc))).is_ok());
                assert!(a.replace(Some(item(3, &dc))).is_err()); // rejected value drops once
            })
            .join()
            .unwrap();
            let mut reused = c.register().unwrap();
            let g = reused.pin().unwrap();
            assert_eq!(g.load().unwrap().id, 2);
            for _ in 0..3 {
                assert!(!c.advance());
            }
            assert_eq!(c.stats().retained_nodes, 2);
            drop(g);
            drop(reused);
            assert_eq!(d[0].load(Ordering::SeqCst), 0);
            resume_tx.send(()).unwrap();
            reader.join().unwrap();
            assert!(c.advance());
            assert!(c.advance());
            drop(c);
            exact(&d);
        });
    }
    #[test]
    fn concurrent_pin_replace_and_advancers() {
        model(|| {
            let d = counters(2);
            let c = Arc::new(Collector::new(2, 1, Some(item(0, &d))).unwrap());
            let a = c.clone();
            let reader = thread::spawn(move || {
                let mut p = a.register().unwrap();
                let g = p.pin().unwrap();
                let v = g.load().unwrap();
                thread::yield_now();
                assert!(v.id < 2);
                assert_eq!(v.drops[v.id].load(Ordering::SeqCst), 0);
            });
            let a = c.clone();
            let dc = d.clone();
            let writer = thread::spawn(move || {
                assert!(a.replace(Some(item(1, &dc))).is_ok());
                a.advance();
                a.advance();
            });
            let a = c.clone();
            let other_reader = thread::spawn(move || {
                let mut p = a.register().unwrap();
                let g = p.pin().unwrap();
                let v = g.load().unwrap();
                assert_eq!(v.drops[v.id].load(Ordering::SeqCst), 0);
            });
            c.advance();
            c.advance();
            other_reader.join().unwrap();
            reader.join().unwrap();
            writer.join().unwrap();
            drop(c);
            exact(&d);
        });
    }
    #[test]
    fn rotation_forgotten_pin_shutdown() {
        model(|| {
            let mut c = Collector::new(1, 1, Some(9)).unwrap();
            let mut p = c.register().unwrap();
            std::mem::forget(p.pin().unwrap());
            assert!(matches!(p.pin(), Err(Error::AlreadyPinned)));
            drop(p);
            for _ in 0..7 {
                assert!(c.advance());
            }
            c.shutdown().unwrap();
            assert!(matches!(c.register(), Err(Error::Closed)));
            assert!(c.replace(Some(10)).is_err());
        });
    }
}
