#![deny(unsafe_op_in_unsafe_fn)]
#[cfg(test)]
mod platform {
    pub(crate) use loom::cell::UnsafeCell;
    pub(crate) use loom::sync::Arc;
    pub(crate) use loom::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};
}
// The actual production algorithm, payload access, admission and destructors.
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../../crates/stratum-skiplist/src/skiplist.rs"]
mod skiplist;
#[cfg(test)]
mod tests {
    #![forbid(unsafe_code)]
    use super::skiplist::{Error, Limits, SkipList};
    use loom::{sync::Arc, thread};
    fn model(f: impl Fn() + Sync + Send + 'static) {
        let mut b = loom::model::Builder::new();
        b.preemption_bound = Some(2);
        b.max_branches = 2000;
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let executions = count.clone();
        b.check(move || {
            f();
            executions.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });
        println!(
            "completed_executions={} preemption_bound=2 max_branches=2000 permutation_limit=none",
            count.load(std::sync::atomic::Ordering::Relaxed)
        );
    }
    #[test]
    fn publication_reader() {
        model(|| {
            let t = Arc::new(SkipList::new(Limits::default()));
            let a = t.clone();
            let writer = thread::spawn(move || {
                a.insert_with_height(b"k", 7, Some(b"initialized"), 1)
                    .unwrap()
            });
            thread::yield_now();
            if let Some(r) = t.get(b"k").unwrap() {
                assert_eq!(r.sequence, 7);
                assert_eq!(r.value, Some(b"initialized".as_slice()));
            }
            writer.join().unwrap();
            assert_eq!(t.get(b"k").unwrap().unwrap().sequence, 7);
            let stats = t.statistics();
            drop(t);
            assert_eq!(stats.allocated(), 1);
            assert_eq!(stats.dropped(), 1);
        });
    }
    #[test]
    fn same_key_different_sequence_and_partial_towers() {
        model(|| {
            let t = Arc::new(SkipList::new(Limits::default()));
            let a = t.clone();
            let writer = thread::spawn(move || {
                a.hooked_insert(b"k", 1, 2, |_, _| {}, thread::yield_now)
                    .unwrap()
            });
            t.insert_with_height(b"k", 2, None, 1).unwrap();
            assert_eq!(t.get(b"k").unwrap().unwrap().sequence, 2);
            writer.join().unwrap();
            let rows: Vec<_> = t.iter().take(3).map(|r| r.sequence).collect();
            assert_eq!(rows, [2, 1]);
            assert_eq!(t.get(b"k").unwrap().unwrap().value, None);
            let stats = t.statistics();
            drop(t);
            assert_eq!(stats.allocated(), 2);
            assert_eq!(stats.dropped(), 2);
        });
    }
    #[test]
    fn duplicate_conflict_and_reservation_refund() {
        model(|| {
            let t = Arc::new(SkipList::new(Limits::default()));
            let a = t.clone();
            let writer = thread::spawn(move || a.insert_with_height(b"k", 1, None, 1));
            let result = t.insert_with_height(b"k", 1, None, 1);
            let other = writer.join().unwrap();
            assert!(matches!(
                (result, other),
                (Ok(()), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(()))
            ));
            assert_eq!(t.reserved_bytes(), SkipList::node_charge(1, 0, 1).unwrap());
            assert_eq!(t.iter().take(2).count(), 1);
            let stats = t.statistics();
            drop(t);
            assert_eq!(stats.allocated(), 2);
            assert_eq!(stats.dropped(), 2);
        });
    }
    #[test]
    fn racing_tiny_budget_cannot_overadmit() {
        model(|| {
            let charge = SkipList::node_charge(1, 0, 1).unwrap();
            let t = Arc::new(SkipList::new(Limits {
                max_bytes: charge,
                ..Limits::default()
            }));
            let a = t.clone();
            let writer = thread::spawn(move || a.insert_with_height(b"a", 1, None, 1));
            let result = t.insert_with_height(b"b", 2, None, 1);
            let other = writer.join().unwrap();
            assert!(matches!(
                (result, other),
                (Ok(()), Err(Error::Capacity)) | (Err(Error::Capacity), Ok(()))
            ));
            assert_eq!(t.reserved_bytes(), charge);
            assert_eq!(t.iter().take(2).count(), 1);
        });
    }
}
