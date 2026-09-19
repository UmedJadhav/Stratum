use super::*;
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
};
struct Item {
    id: usize,
    drops: Arc<Vec<AtomicUsize>>,
}
impl Drop for Item {
    fn drop(&mut self) {
        assert_eq!(self.drops[self.id].fetch_add(1, Ordering::SeqCst), 0);
    }
}
fn counters(n: usize) -> Arc<Vec<AtomicUsize>> {
    Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect())
}
fn item(id: usize, drops: &Arc<Vec<AtomicUsize>>) -> Item {
    Item {
        id,
        drops: drops.clone(),
    }
}
fn exact(drops: &Arc<Vec<AtomicUsize>>) {
    for d in drops.iter() {
        assert_eq!(d.load(Ordering::SeqCst), 1);
    }
}
#[test]
fn paused_reader_two_bags_retiring_thread_exit_stress() {
    for _ in 0..100 {
        let d = counters(5);
        let c = Collector::new(2, 2, Some(item(0, &d))).unwrap();
        let loaded = Barrier::new(2);
        let resume = Barrier::new(2);
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut p = c.register().unwrap();
                let g = p.pin().unwrap();
                let value = g.load().unwrap();
                assert_eq!(value.id, 0);
                loaded.wait();
                resume.wait();
                assert_eq!(d[0].load(Ordering::SeqCst), 0);
                assert_eq!(value.id, 0);
            });
            loaded.wait();
            s.spawn(|| {
                let _p = c.register().unwrap();
                assert!(c.replace(Some(item(1, &d))).is_ok());
                assert!(c.replace(Some(item(2, &d))).is_ok());
                assert!(c.advance());
                assert!(c.replace(Some(item(3, &d))).is_ok());
                assert!(c.replace(None).is_ok());
            })
            .join()
            .unwrap(); // retiring participant exits with 4 retained
            for _ in 0..30 {
                assert!(!c.advance());
            }
            let rejected = c.replace(Some(item(4, &d))); // null publication is allowed
            assert!(rejected.is_ok());
            assert!(c.replace(None).is_err()); // full bag: does not unlink current
            let stats = c.stats();
            assert_eq!(stats.retained_nodes, 4);
            assert_eq!(stats.backpressure, 1);
            for n in 0..4 {
                assert_eq!(d[n].load(Ordering::SeqCst), 0);
            }
            // Released writer slot may be reused without clearing the reader's pin.
            let mut p = c.register().unwrap();
            let g = p.pin().unwrap();
            assert_eq!(g.load().unwrap().id, 4);
            drop(g);
            drop(p);
            resume.wait();
        });
        for _ in 0..4 {
            assert!(c.advance());
        }
        assert_eq!(c.stats().retained_nodes, 0);
        drop(c);
        exact(&d);
    }
}
#[test]
fn full_bag_returns_original_and_preserves_publication() {
    let c = Collector::new(1, 1, Some(Box::new(0))).unwrap();
    c.replace(Some(Box::new(1))).unwrap();
    let value = Box::new(2);
    let address = (&*value) as *const i32;
    let value = c.replace(Some(value)).unwrap_err().unwrap();
    assert_eq!((&*value) as *const i32, address);
    let mut p = c.register().unwrap();
    let g = p.pin().unwrap();
    assert_eq!(**g.load().unwrap(), 1);
    assert_eq!(c.stats().retained_nodes, 1);
}
#[test]
fn slots_forgotten_pin_shutdown_and_zero_sized_values() {
    assert!(matches!(
        Collector::<()>::new(0, 1, None),
        Err(Error::InvalidCapacity)
    ));
    assert!(matches!(
        Collector::<u64>::new(1, usize::MAX, None),
        Err(Error::InvalidCapacity)
    ));
    assert!(matches!(
        Collector::<()>::new(usize::MAX, 1, None),
        Err(Error::InvalidCapacity)
    ));
    assert!(matches!(
        Collector::<()>::new(1, usize::MAX, None),
        Err(Error::InvalidCapacity)
    ));
    let mut c = Collector::new(1, 1, Some(())).unwrap();
    let mut p = c.register().unwrap();
    assert!(matches!(c.register(), Err(Error::ParticipantsFull)));
    std::mem::forget(p.pin().unwrap());
    assert!(matches!(p.pin(), Err(Error::AlreadyPinned)));
    drop(p); // forgotten guard has no reachable loaded references
    let mut p = c.register().unwrap();
    assert!(p.pin().unwrap().load().is_some());
    drop(p);
    c.shutdown().unwrap();
    assert_eq!(c.stats().retained_nodes, 0);
    assert!(matches!(c.register(), Err(Error::Closed)));
    assert_eq!(c.replace(Some(())), Err(Some(())));
    assert!(!c.advance());
    let mut c = Collector::<()>::new(1, 1, None).unwrap();
    std::mem::forget(c.register().unwrap());
    assert_eq!(c.shutdown(), Err(Error::Busy));
}
#[test]
fn concurrent_advancers_and_readers_exact_destructors() {
    const N: usize = 2000;
    let d = counters(N);
    let c = Collector::new(4, 3, Some(item(0, &d))).unwrap();
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                for _ in 0..N * 4 {
                    c.advance();
                    std::thread::yield_now();
                }
            });
        }
        for _ in 0..2 {
            s.spawn(|| {
                let mut p = c.register().unwrap();
                for _ in 0..N {
                    let g = p.pin().unwrap();
                    if let Some(v) = g.load() {
                        assert!(v.id < N);
                        assert_eq!(d[v.id].load(Ordering::SeqCst), 0);
                    }
                }
            });
        }
        for id in 1..N {
            let mut value = Some(item(id, &d));
            while let Err(v) = c.replace(value) {
                value = v;
                c.advance();
                std::thread::yield_now();
            }
        }
    });
    drop(c);
    exact(&d);
}
#[test]
fn three_epoch_rotation_repeated_without_integer_age() {
    let d = counters(301);
    let c = Collector::new(1, 1, Some(item(0, &d))).unwrap();
    for i in 0..300 {
        let mut p = c.register().unwrap();
        let g = p.pin().unwrap();
        let v = g.load().unwrap();
        assert!(c.replace(Some(item(i + 1, &d))).is_ok());
        assert!(c.advance());
        assert!(!c.advance());
        assert_eq!(v.id, i);
        assert_eq!(d[i].load(Ordering::SeqCst), 0);
        drop(g);
        drop(p);
        assert!(c.advance());
        assert_eq!(d[i].load(Ordering::SeqCst), 1);
    }
    drop(c);
    exact(&d);
}

#[test]
fn aligned_payload_and_destructor_panic_leave_valid_ownership() {
    #[repr(align(128))]
    struct Aligned {
        id: usize,
        drops: Arc<Vec<AtomicUsize>>,
    }
    impl Drop for Aligned {
        fn drop(&mut self) {
            assert_eq!(self.drops[self.id].fetch_add(1, Ordering::SeqCst), 0);
            if self.id == 0 {
                panic!("deliberate destructor panic");
            }
        }
    }
    let d = counters(3);
    let c = Collector::new(
        1,
        2,
        Some(Aligned {
            id: 0,
            drops: d.clone(),
        }),
    )
    .unwrap();
    {
        let mut p = c.register().unwrap();
        let g = p.pin().unwrap();
        let v = g.load().unwrap();
        assert_eq!((&*v as *const Aligned) as usize % 128, 0);
    }
    for id in 1..3 {
        assert!(
            c.replace(Some(Aligned {
                id,
                drops: d.clone()
            }))
            .is_ok()
        );
    }
    assert!(c.advance());
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| c.advance())).is_err());
    assert_eq!(c.stats().retained_nodes, 1);
    for _ in 0..3 {
        c.advance();
    }
    assert_eq!(c.stats().retained_nodes, 0);
    drop(c);
    exact(&d);
}
