#![forbid(unsafe_code)]
use super::*;
use std::{
    cmp::Reverse,
    collections::BTreeMap,
    sync::{Arc, Barrier},
    thread,
};
fn table() -> SkipList {
    SkipList::new(Limits::default())
}
fn assert_sorted(t: &SkipList, expected: usize) {
    let rows: Vec<_> = t
        .iter()
        .take(expected + 1)
        .map(|r| (r.key.to_vec(), Reverse(r.sequence)))
        .collect();
    assert_eq!(rows.len(), expected, "length or cycle");
    assert!(rows.windows(2).all(|w| w[0] < w[1]));
}
#[test]
fn first_single_threaded_against_btree_then_atomic() {
    let mut first = single::SingleSkipList::default();
    let atomic = table();
    let mut oracle = BTreeMap::<Vec<u8>, (u64, Option<Vec<u8>>)>::new();
    let keys: &[&[u8]] = &[b"", b"a", b"a\0", b"ab", b"\0", b"\xff", b"\xff\0"];
    let mut seed = 424242_u64;
    for seq in 1..=2000_u64 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let key = keys[seed as usize % keys.len()];
        let bytes = seq.to_be_bytes();
        let value = (!seed.is_multiple_of(5)).then_some(bytes.as_slice());
        let height = deterministic_height(key, seq);
        first.insert(key, seq, value, height).unwrap();
        atomic.insert_with_height(key, seq, value, height).unwrap();
        oracle.insert(key.to_vec(), (seq, value.map(<[u8]>::to_vec)));
        for &query in keys {
            let expected = oracle.get(query).map(|(s, v)| (*s, v.as_deref()));
            assert_eq!(first.get(query).map(|r| (r.sequence, r.value)), expected);
            assert_eq!(
                atomic.get(query).unwrap().map(|r| (r.sequence, r.value)),
                expected
            );
        }
    }
    assert_sorted(&atomic, 2000);
}
#[test]
fn tall_old_short_new_late_old_and_tombstones() {
    let t = table();
    t.insert_with_height(b"a", 10, Some(b"old"), 12).unwrap();
    t.insert_with_height(b"a", 20, None, 1).unwrap();
    assert_eq!(t.get(b"a").unwrap().unwrap().value, None);
    t.insert_with_height(b"a", 30, Some(b""), 1).unwrap();
    t.insert_with_height(b"a", 5, Some(b"late old"), 12)
        .unwrap();
    assert_eq!(t.get(b"a").unwrap().unwrap().sequence, 30);
    assert_eq!(t.get(b"a").unwrap().unwrap().value, Some(b"".as_slice()));
    t.insert(b"absent", u64::MAX, None).unwrap();
    assert!(t.get(b"absent").unwrap().unwrap().value.is_none());
    assert!(t.get(b"missing").unwrap().is_none());
    assert_sorted(&t, 5);
}
#[test]
fn exact_admission_and_unpublished_drop() {
    let charge = SkipList::node_charge(1, 1, 1).unwrap();
    let t = SkipList::new(Limits {
        max_key: 1,
        max_value: 1,
        max_bytes: charge * 2,
    });
    let stats = t.statistics();
    t.insert_with_height(b"k", 1, Some(b"v"), 1).unwrap();
    assert_eq!(t.insert_with_height(b"k", 1, None, 1), Err(Error::Conflict));
    assert_eq!(stats.allocated(), 2);
    assert_eq!(stats.dropped(), 1);
    assert_eq!(t.reserved_bytes(), charge);
    t.insert_with_height(b"k", 2, Some(b"x"), 1).unwrap();
    assert_eq!(t.insert_with_height(b"z", 3, None, 1), Err(Error::Capacity));
    assert_eq!(t.reserved_bytes(), charge * 2);
    assert_eq!(t.insert(b"xx", 4, None), Err(Error::KeyTooLarge));
    assert_eq!(t.get(b"xx"), Err(Error::KeyTooLarge));
    assert_eq!(t.insert(b"x", 4, Some(b"xx")), Err(Error::ValueTooLarge));
    assert_eq!(t.insert(b"x", 0, None), Err(Error::ZeroSequence));
    assert_eq!(
        t.insert_with_height(b"x", 4, None, 0),
        Err(Error::InvalidHeight)
    );
    assert_eq!(
        SkipList::node_charge(usize::MAX, 1, 1),
        Err(Error::Overflow)
    );
    drop(t);
    assert_eq!(stats.allocated(), 3);
    assert_eq!(stats.dropped(), 3);
}
#[test]
fn real_cas_collision_and_conflicting_sequence_free_once() {
    for equal in [false, true] {
        let t = Arc::new(table());
        let barrier = Arc::new(Barrier::new(2));
        let joins: Vec<_> = (0..2)
            .map(|i| {
                let t = t.clone();
                let b = barrier.clone();
                thread::spawn(move || {
                    t.hooked_insert(
                        b"k",
                        if equal { 1 } else { i + 1 },
                        3,
                        |level, attempt| {
                            if level == 0 && attempt == 0 {
                                b.wait();
                            }
                        },
                        || {},
                    )
                })
            })
            .collect();
        let results: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
        assert_eq!(
            results.iter().filter(|r| r.is_ok()).count(),
            if equal { 1 } else { 2 }
        );
        if equal {
            assert!(results.contains(&Err(Error::Conflict)));
        }
        let stats = t.statistics();
        assert!(stats.retries() >= 1);
        assert_sorted(&t, if equal { 1 } else { 2 });
        drop(t);
        assert_eq!(stats.allocated(), 2);
        assert_eq!(stats.dropped(), 2);
    }
}
#[test]
fn delayed_upper_links_readers_and_interleaved_towers() {
    let t = Arc::new(table());
    t.insert_with_height(b"k", 1, Some(b"old"), 12).unwrap();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let a = t.clone();
    let writer = thread::spawn(move || {
        a.hooked_insert(
            b"k",
            2,
            8,
            |_, _| {},
            || {
                ready_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
            },
        )
    });
    ready_rx.recv().unwrap();
    assert_eq!(t.get(b"k").unwrap().unwrap().sequence, 2);
    assert_sorted(&t, 2);
    t.insert_with_height(b"k", 3, None, 1).unwrap();
    t.insert_with_height(b"j", 4, Some(b"before"), 10).unwrap();
    t.insert_with_height(b"l", 5, Some(b"after"), 10).unwrap();
    assert_eq!(t.get(b"k").unwrap().unwrap().sequence, 3);
    resume_tx.send(()).unwrap();
    writer.join().unwrap().unwrap();
    assert_sorted(&t, 5);
    assert_eq!(t.get(b"k").unwrap().unwrap().value, None);
}
#[test]
fn panic_after_publication_retains_node_and_charge() {
    let t = table();
    let stats = t.statistics();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = t.hooked_insert(b"k", 1, 12, |_, _| {}, || panic!("stop upper links"));
    }));
    assert!(r.is_err());
    assert_eq!(t.get(b"k").unwrap().unwrap().sequence, 1);
    assert!(t.reserved_bytes() > 0);
    assert_eq!(stats.dropped(), 0);
    t.insert_with_height(b"k", 2, None, 1).unwrap();
    assert_sorted(&t, 2);
    drop(t);
    assert_eq!(stats.dropped(), 2);
}
#[test]
fn overlapping_readers_same_and_distinct_key_writers() {
    let t = Arc::new(table());
    let start = Arc::new(Barrier::new(5));
    thread::scope(|s| {
        for worker in 0..4_u64 {
            let t = &t;
            let start = &start;
            s.spawn(move || {
                start.wait();
                for n in 1..=300_u64 {
                    let seq = n * 4 + worker;
                    t.insert(b"hot", seq, (n % 7 != 0).then_some(b"v".as_slice()))
                        .unwrap();
                    t.insert(&seq.to_be_bytes(), seq, Some(b"v")).unwrap();
                }
            });
        }
        start.wait();
        let mut last = 0;
        for _ in 0..1000 {
            if let Some(r) = t.get(b"hot").unwrap() {
                assert!(r.sequence >= last);
                last = r.sequence;
            }
            let rows: Vec<_> = t
                .iter()
                .take(2401)
                .map(|r| (r.key.to_vec(), Reverse(r.sequence)))
                .collect();
            assert!(rows.len() <= 2400);
            assert!(rows.windows(2).all(|w| w[0] < w[1]));
        }
    });
    assert_eq!(t.get(b"hot").unwrap().unwrap().sequence, 1203);
    assert_sorted(&t, 2400);
    let stats = t.statistics();
    drop(t);
    assert_eq!(stats.allocated(), 2400);
    assert_eq!(stats.dropped(), 2400);
}
#[test]
fn freeze_requires_sole_owner_and_preserves_failed_unwrap() {
    let t = Arc::new(table());
    t.insert(b"k", 1, Some(b"v")).unwrap();
    let reader = t.clone();
    let t = match Arc::try_unwrap(t) {
        Ok(_) => panic!("reader still owns table"),
        Err(original) => original,
    };
    assert_eq!(t.get(b"k").unwrap().unwrap().value, Some(b"v".as_slice()));
    t.insert(b"k", 2, None).unwrap();
    drop(reader);
    let table = match Arc::try_unwrap(t) {
        Ok(table) => table,
        Err(_) => panic!("sole owner expected"),
    };
    let frozen = table.freeze();
    assert_eq!(frozen.iter().count(), 2);
    assert_eq!(frozen.get(b"k").unwrap().unwrap().sequence, 2);
}
#[test]
fn heights_reproducible_and_varied() {
    let heights: Vec<_> = (1..1000).map(|s| deterministic_height(b"k", s)).collect();
    assert!(heights.iter().all(|h| (1..=12).contains(h)));
    assert!(heights.contains(&1));
    assert!(heights.iter().any(|h| *h >= 6));
    assert_eq!(
        heights,
        (1..1000)
            .map(|s| deterministic_height(b"k", s))
            .collect::<Vec<_>>()
    );
}

#[test]
fn owned_get_survives_overwrite_and_destruction() {
    let t = table();
    let mut input = b"original".to_vec();
    t.insert(b"k", 1, Some(&input)).unwrap();
    input.fill(0);
    let mut owned = t.get_owned(b"k").unwrap().unwrap();
    t.insert(b"k", 2, None).unwrap();
    assert_eq!(t.get_owned(b"k").unwrap(), None);
    drop(t);
    assert_eq!(owned, b"original");
    owned.fill(1);
}

#[test]
fn cancellation_before_publication_refunds_and_frees_exactly_once() {
    let t = table();
    let stats = t.statistics();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = t.hooked_insert(b"k", 1, 2, |_, _| panic!("cancel unpublished"), || {});
    }));
    assert!(result.is_err());
    assert_eq!(t.reserved_bytes(), 0);
    assert!(t.get(b"k").unwrap().is_none());
    assert_eq!(stats.allocated(), 1);
    assert_eq!(stats.dropped(), 1);
    drop(t);
    assert_eq!(stats.dropped(), 1);
}

#[test]
fn shuffled_all_version_internal_key_oracle() {
    let t = table();
    let mut first = single::SingleSkipList::default();
    let mut versions = BTreeMap::new();
    // Multiplication by 37 permutes 0..256; arrival order differs from sequence.
    for n in 0..257_u64 {
        let sequence = (n * 37) % 257 + 1;
        let key = [(sequence % 5) as u8, 0, 255];
        let value = sequence.to_be_bytes();
        let value = (!sequence.is_multiple_of(3)).then_some(value.as_slice());
        let height = deterministic_height(&key, sequence);
        t.insert_with_height(&key, sequence, value, height).unwrap();
        first.insert(&key, sequence, value, height).unwrap();
        versions.insert((key.to_vec(), Reverse(sequence)), value.map(<[u8]>::to_vec));
        for k in 0..5_u8 {
            let query = [k, 0, 255];
            let expected = versions
                .iter()
                .find(|((key, _), _)| key == &query)
                .map(|((_, Reverse(seq)), value)| (*seq, value.as_deref()));
            assert_eq!(
                t.get(&query).unwrap().map(|r| (r.sequence, r.value)),
                expected
            );
            assert_eq!(first.get(&query).map(|r| (r.sequence, r.value)), expected);
        }
    }
    let actual: Vec<_> = t
        .iter()
        .map(|r| {
            (
                (r.key.to_vec(), Reverse(r.sequence)),
                r.value.map(<[u8]>::to_vec),
            )
        })
        .collect();
    assert_eq!(actual, versions.into_iter().collect::<Vec<_>>());
}

#[test]
fn forced_upper_level_cas_retry_preserves_both_published_nodes() {
    let t = Arc::new(table());
    let barrier = Arc::new(Barrier::new(2));
    let joins: Vec<_> = (1..=2)
        .map(|seq| {
            let t = t.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                t.hooked_insert(
                    b"k",
                    seq,
                    3,
                    |level, attempt| {
                        if level == 1 && attempt == 0 {
                            barrier.wait();
                        }
                    },
                    || {},
                )
                .unwrap()
            })
        })
        .collect();
    for join in joins {
        join.join().unwrap();
    }
    assert!(t.statistics().retries() >= 1);
    assert_sorted(&t, 2);
    assert_eq!(t.get(b"k").unwrap().unwrap().sequence, 2);
    let stats = t.statistics();
    drop(t);
    assert_eq!(stats.allocated(), 2);
    assert_eq!(stats.dropped(), 2);
}
