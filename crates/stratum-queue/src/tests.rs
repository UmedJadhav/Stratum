use super::{Layout, Queue, baseline::MutexQueue};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
#[test]
fn capacity_and_original_value() {
    for n in [0, 1, 3, usize::MAX] {
        assert!(Queue::<u8>::new(n, Layout::Compact).is_err());
    }
    let q = Queue::new(2, Layout::Compact).unwrap();
    assert_eq!(q.capacity(), 2);
    q.try_push(Box::new(1)).unwrap();
    q.try_push(Box::new(2)).unwrap();
    let v = Box::new(3);
    let addr = std::ptr::from_ref(v.as_ref());
    let rejected = q.try_push(v).unwrap_err();
    assert_eq!(addr, std::ptr::from_ref(rejected.as_ref()));
    assert_eq!(q.try_pop(), Some(Box::new(1)));
    assert_eq!(q.try_pop(), Some(Box::new(2)));
    assert_eq!(q.try_pop(), None);
}
#[test]
fn oracle_and_reduced_wrap() {
    let q = Queue::small(2, 4);
    let baseline = MutexQueue::new(2);
    let mut seed = 0x51a7_u64;
    for i in 0..10000 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        if seed & 1 == 0 {
            let expected = baseline.try_push(i);
            let mut actual = q.try_push(i);
            // Rollover rejects once and rebases only when drained. If the oracle
            // accepted but epoch is exhausted with retained items, drain both.
            if expected.is_ok() && actual.is_err() {
                while let Some(v) = q.try_pop() {
                    assert_eq!(baseline.try_pop(), Some(v));
                }
                assert_eq!(baseline.try_pop(), Some(i));
                while actual.is_err() {
                    actual = q.try_push(i);
                }
                baseline.try_push(i).unwrap();
            }
            assert_eq!(actual, expected);
        } else {
            assert_eq!(q.try_pop(), baseline.try_pop());
        }
    }
    while let Some(v) = baseline.try_pop() {
        assert_eq!(q.try_pop(), Some(v));
    }
}
#[test]
fn paused_producer_minimized_counterexample() {
    let q = Arc::new(Queue::new(2, Layout::Padded).unwrap());
    let (reserved, seen) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let a = q.clone();
    let t = std::thread::spawn(move || {
        a.paused_push(1, || {
            reserved.send(()).unwrap();
            wait.recv().unwrap();
        })
        .unwrap()
    });
    seen.recv().unwrap();
    println!("P0 id=1 reserved ticket=0; publication paused");
    q.try_push(2).unwrap();
    println!("P1 id=2 published ticket=1; push returned Ok");
    assert_eq!(q.try_pop(), None);
    println!("pop=None while id=2 is published: unavailability is not global empty");
    resume.send(()).unwrap();
    t.join().unwrap();
    assert_eq!(q.try_pop(), Some(1));
    assert_eq!(q.try_pop(), Some(2));
    println!("P0 resumed; drained ids=[1,2]; accepted=2 consumed=2 remaining=0");
}
#[test]
fn every_owner_drops_once() {
    struct Item(usize, Arc<Vec<AtomicUsize>>);
    impl Drop for Item {
        fn drop(&mut self) {
            assert_eq!(self.1[self.0].fetch_add(1, Ordering::SeqCst), 0);
        }
    }
    let counts = Arc::new((0..3).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
    let q = Queue::new(2, Layout::Compact).unwrap();
    assert!(q.try_push(Item(0, counts.clone())).is_ok());
    assert!(q.try_push(Item(1, counts.clone())).is_ok());
    drop(q.try_push(Item(2, counts.clone())).err().unwrap());
    drop(q.try_pop());
    drop(q);
    assert!(counts.iter().all(|c| c.load(Ordering::SeqCst) == 1));
}
#[test]
fn zero_sized_payload() {
    let q = Queue::new(2, Layout::Compact).unwrap();
    q.try_push(()).unwrap();
    assert_eq!(q.try_pop(), Some(()));
}

#[test]
fn concurrent_reduced_epochs_reconcile_every_id() {
    let q = Arc::new(Queue::small(2, 3));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let consumers: Vec<_> = (0..2)
        .map(|_| {
            let q = q.clone();
            let done = done.clone();
            std::thread::spawn(move || {
                let mut ids = Vec::new();
                while !done.load(Ordering::Acquire) {
                    if let Some(v) = q.try_pop() {
                        ids.push(v)
                    } else {
                        std::thread::yield_now();
                    }
                }
                ids
            })
        })
        .collect();
    let producers: Vec<_> = (0..2)
        .map(|p| {
            let q = q.clone();
            std::thread::spawn(move || {
                for id in p * 1000..(p + 1) * 1000 {
                    let mut v = id;
                    loop {
                        match q.try_push(v) {
                            Ok(()) => break,
                            Err(x) => {
                                v = x;
                                std::thread::yield_now();
                            }
                        }
                    }
                }
            })
        })
        .collect();
    for p in producers {
        p.join().unwrap();
    }
    done.store(true, Ordering::Release);
    let mut ids = Vec::new();
    for c in consumers {
        ids.extend(c.join().unwrap());
    }
    while let Some(v) = q.try_pop() {
        ids.push(v);
    }
    ids.sort_unstable();
    assert_eq!(ids, (0..2000).collect::<Vec<_>>());
}
