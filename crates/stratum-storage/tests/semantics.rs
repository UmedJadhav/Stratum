use stratum_storage::{Error, Limits, Store, ValueState};

fn limits() -> Limits {
    Limits {
        max_key_bytes: 4,
        max_value_bytes: 8,
        max_payload_bytes: 256,
        max_entries: 4,
    }
}

#[test]
fn first_learning_trace_checks_every_intermediate_read() {
    let mut store = Store::new(limits());
    assert_eq!(store.get(b"a"), Ok(None));
    for (expected_sequence, value) in [(1, Some(b"1")), (2, Some(b"2")), (3, None), (4, Some(b"3"))]
    {
        let seq = match value {
            Some(value) => store.put(b"a", value),
            None => store.delete(b"a"),
        }
        .unwrap();
        assert_eq!(seq.as_u64(), expected_sequence);
        assert_eq!(store.get(b"a").unwrap(), value.map(|v| v.to_vec()));
        assert_eq!(store.iter().next().unwrap().1.sequence(), seq);
    }
}

#[test]
fn empty_value_missing_and_tombstone_are_distinct() {
    let mut store = Store::new(limits());
    assert_eq!(store.get(b""), Ok(None));
    assert_eq!(store.iter().count(), 0);
    store.put(b"", b"").unwrap();
    assert_eq!(store.get(b""), Ok(Some(vec![])));
    assert_eq!(store.usage().payload_bytes, 16);
    store.delete(b"").unwrap();
    assert_eq!(store.get(b""), Ok(None));
    assert_eq!(
        store.iter().next().unwrap().1.state(),
        &ValueState::Tombstone
    );
    assert_eq!(store.usage().entries, 1);
    assert_eq!(store.live_iter().count(), 0);
    assert_eq!(store.delete(b"").unwrap().as_u64(), 3);
}

#[test]
fn owned_get_survives_replacement_and_caller_mutation() {
    let mut store = Store::new(limits());
    store.put(b"a", b"old").unwrap();
    let mut result = store.get(b"a").unwrap().unwrap();
    result[0] = b'X';
    assert_eq!(store.get(b"a").unwrap().unwrap(), b"old");
    store.put(b"a", b"new").unwrap();
    store.delete(b"a").unwrap();
    drop(store);
    assert_eq!(result, b"Xld");
}

#[test]
fn sorted_iteration_includes_tombstones_and_binary_prefix_keys() {
    let mut store = Store::new(Limits {
        max_entries: 8,
        ..limits()
    });
    for key in [b"a\0".as_slice(), b"\xff", b"ab", b"a", b"\0", b""] {
        store.put(key, b"\xff\0").unwrap();
    }
    store.delete(b"a").unwrap();
    let keys: Vec<_> = store.iter().map(|(key, _)| key).collect();
    assert_eq!(keys, [b"".as_slice(), b"\0", b"a", b"a\0", b"ab", b"\xff"]);
    assert_eq!(store.live_iter().count(), 5);
    assert_eq!(store.iter().next_back().unwrap().0, b"\xff");
}

#[test]
fn size_rejections_preserve_full_state_and_sequence() {
    let mut store = Store::new(limits());
    store.put(b"abcd", b"12345678").unwrap(); // exact key and value boundaries
    let before = (
        store.usage(),
        store.last_sequence(),
        store
            .iter()
            .map(|(k, v)| (k.to_vec(), v.clone()))
            .collect::<Vec<_>>(),
    );
    assert!(matches!(
        store.put(b"abcd", b"123456789"),
        Err(Error::ValueTooLarge { .. })
    ));
    assert!(matches!(
        store.put(b"abcde", b"x"),
        Err(Error::KeyTooLarge { .. })
    ));
    assert!(matches!(
        store.get(b"abcde"),
        Err(Error::KeyTooLarge { .. })
    ));
    assert!(matches!(
        store.delete(b"abcde"),
        Err(Error::KeyTooLarge { .. })
    ));
    let after = (
        store.usage(),
        store.last_sequence(),
        store
            .iter()
            .map(|(k, v)| (k.to_vec(), v.clone()))
            .collect::<Vec<_>>(),
    );
    assert_eq!(before, after);
    assert_eq!(store.put(b"abcd", b"ok").unwrap().as_u64(), 2);
}

#[test]
fn exact_payload_capacity_shrinking_replacement_and_delete_accounting() {
    let mut store = Store::new(Limits {
        max_value_bytes: 64,
        max_payload_bytes: 54,
        ..limits()
    });
    store.put(b"a", &[7; 37]).unwrap(); // 1 + 37 + 16 = 54
    assert_eq!(store.usage().payload_bytes, 54);
    assert_eq!(
        store.put(b"a", &[7; 38]),
        Err(Error::PayloadLimit {
            required: 55,
            limit: 54
        })
    );
    assert_eq!(store.get(b"a").unwrap().unwrap(), vec![7; 37]);
    assert_eq!(store.last_sequence().as_u64(), 1);
    assert_eq!(store.usage().payload_bytes, 54);
    store.put(b"a", b"1").unwrap(); // 18, releases 36 logical bytes
    assert_eq!(store.usage().payload_bytes, 18);
    store.put(b"b", &[7; 19]).unwrap(); // 18 + 36 = 54
    assert_eq!(store.usage().payload_bytes, 54);
    assert_eq!(
        store.delete(b"c"),
        Err(Error::PayloadLimit {
            required: 71,
            limit: 54
        })
    );
    store.delete(b"b").unwrap();
    assert_eq!(store.usage().payload_bytes, 35); // live a:18, tombstone b:17
    store.delete(b"c").unwrap();
    assert_eq!(store.usage().payload_bytes, 52);
}

#[test]
fn entry_limit_counts_tombstones_and_allows_replacements() {
    let mut store = Store::new(Limits {
        max_entries: 1,
        ..limits()
    });
    store.delete(b"a").unwrap();
    assert_eq!(store.usage().entries, 1);
    assert_eq!(store.usage().payload_bytes, 17);
    assert_eq!(
        store.delete(b"b"),
        Err(Error::EntryLimit {
            required: 2,
            limit: 1
        })
    );
    assert_eq!(
        store.put(b"b", b""),
        Err(Error::EntryLimit {
            required: 2,
            limit: 1
        })
    );
    assert_eq!(store.last_sequence().as_u64(), 1);
    store.put(b"a", b"v").unwrap();
    store.delete(b"a").unwrap();
    assert_eq!(store.usage().entries, 1);
}

#[test]
fn zero_limits_and_error_order_are_explicit() {
    let mut store = Store::new(Limits {
        max_key_bytes: 0,
        max_value_bytes: 0,
        max_payload_bytes: 0,
        max_entries: 0,
    });
    assert_eq!(store.get(b""), Ok(None));
    assert_eq!(
        store.delete(b""),
        Err(Error::EntryLimit {
            required: 1,
            limit: 0
        })
    );
    assert!(matches!(
        store.put(b"x", b"x"),
        Err(Error::KeyTooLarge { .. })
    ));
    assert!(matches!(
        store.put(b"", b"x"),
        Err(Error::ValueTooLarge { .. })
    ));
    assert_eq!(store.last_sequence().as_u64(), 0);
    let mut one = Store::new(Limits {
        max_entries: 1,
        ..store.limits()
    });
    assert_eq!(
        one.put(b"", b""),
        Err(Error::PayloadLimit {
            required: 16,
            limit: 0
        })
    );
    let mut one = Store::new(Limits {
        max_payload_bytes: 16,
        ..one.limits()
    });
    one.put(b"", b"").unwrap();
    assert_eq!(one.usage().payload_bytes, 16);
    assert_eq!(one.usage().entries, 1);
}

#[test]
fn fixed_width_big_endian_preserves_unsigned_order() {
    assert!(255_u16.to_be_bytes() < 256_u16.to_be_bytes());
    assert!(255_u16.to_le_bytes() > 256_u16.to_le_bytes());
}

#[test]
fn default_limits_match_service_contract() {
    assert_eq!(
        Limits::default(),
        Limits {
            max_key_bytes: 4096,
            max_value_bytes: 1_048_576,
            max_payload_bytes: 33_554_432,
            max_entries: 65_536
        }
    );
}
