use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};
use stratum_format::{Codec, RecordRef};
use stratum_storage::Limits;
use stratum_wal::{Engine, Error};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn dir(label: &str) -> PathBuf {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
    fs::create_dir_all(&root).unwrap();
    let path = root.join(format!(
        "wal-{label}-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&path).unwrap();
    path
}
fn frame(sequence: u64, key: &[u8], value: Option<&[u8]>) -> Vec<u8> {
    Codec::default()
        .encode(RecordRef {
            sequence,
            key,
            value,
        })
        .unwrap()
}
#[test]
fn every_cut_in_final_put_and_delete_then_append_and_restart_twice() {
    for value in [Some(&b"new-value"[..]), None, Some(&b""[..])] {
        let first = frame(1, b"a", Some(b"old"));
        let last = frame(2, b"a", value);
        for cut in 0..=last.len() {
            let p = dir("cut");
            let mut bytes = first.clone();
            bytes.extend_from_slice(&last[..cut]);
            fs::write(p.join("data.wal"), bytes).unwrap();
            let mut e = Engine::open_or_recover(&p, Limits::default()).unwrap();
            let complete = cut == last.len();
            assert_eq!(
                e.get(b"a").unwrap(),
                if complete {
                    value.map(<[u8]>::to_vec)
                } else {
                    Some(b"old".to_vec())
                }
            );
            assert_eq!(
                e.recovery().truncated_bytes,
                if complete { 0 } else { cut as u64 }
            );
            assert_eq!(
                e.put(b"b", b"next").unwrap().as_u64(),
                if complete { 3 } else { 2 }
            );
            drop(e);
            for _ in 0..2 {
                let e = Engine::open_or_recover(&p, Limits::default()).unwrap();
                assert_eq!(e.get(b"b").unwrap(), Some(b"next".to_vec()));
                assert_eq!(e.recovery().truncated_bytes, 0);
            }
            fs::remove_dir_all(p).unwrap();
        }
    }
}
#[test]
fn every_byte_corruption_is_fatal_in_first_and_last_complete_records() {
    let first = frame(1, b"a", Some(b"old"));
    let last = frame(2, b"b", Some(b"new"));
    let bytes = [first, last].concat();
    for byte in 0..bytes.len() {
        let p = dir("corrupt");
        let mut corrupt = bytes.clone();
        corrupt[byte] ^= 0x80;
        fs::write(p.join("data.wal"), &corrupt).unwrap();
        assert!(
            matches!(
                Engine::open_or_recover(&p, Limits::default()),
                Err(Error::Corruption { .. })
            ),
            "byte {byte}"
        );
        assert_eq!(fs::read(p.join("data.wal")).unwrap(), corrupt);
        fs::remove_dir_all(p).unwrap();
    }
}
#[test]
fn stale_replay_incompatible_limits_and_exhaustion() {
    for stale in [1, 2] {
        let p = dir("sequence");
        let bytes = [frame(2, b"a", Some(b"v")), frame(stale, b"a", None)].concat();
        fs::write(p.join("data.wal"), &bytes).unwrap();
        assert!(matches!(
            Engine::open_or_recover(&p, Limits::default()),
            Err(Error::Replay { .. })
        ));
        assert_eq!(fs::read(p.join("data.wal")).unwrap(), bytes);
        fs::remove_dir_all(p).unwrap();
    }
    let p = dir("exhaustion");
    fs::write(p.join("data.wal"), frame(u64::MAX, b"a", Some(b"v"))).unwrap();
    let mut e = Engine::open_or_recover(&p, Limits::default()).unwrap();
    assert!(matches!(e.put(b"b", b"v"), Err(Error::Admission(_))));
    assert!(!e.is_poisoned());
    drop(e);
    let size = fs::metadata(p.join("data.wal")).unwrap().len();
    let limits = Limits {
        max_entries: 0,
        ..Limits::default()
    };
    assert!(matches!(
        Engine::open_or_recover(&p, limits),
        Err(Error::Replay { .. })
    ));
    assert_eq!(fs::metadata(p.join("data.wal")).unwrap().len(), size);
    fs::remove_dir_all(p).unwrap();
}
#[test]
fn same_process_lock_excludes_second_writer_and_releases_on_drop() {
    let p = dir("lock");
    let e = Engine::open_or_recover(&p, Limits::default()).unwrap();
    assert!(matches!(
        Engine::open_or_recover(&p, Limits::default()),
        Err(Error::Locked)
    ));
    drop(e);
    Engine::open_or_recover(&p, Limits::default()).unwrap();
    fs::remove_dir_all(p).unwrap();
}
#[test]
fn reopen_after_each_mutation_preserves_versions_and_empty_semantics() {
    let p = dir("each");
    for i in 1..=100 {
        let mut e = Engine::open_or_recover(&p, Limits::default()).unwrap();
        let seq = if i % 3 == 0 {
            e.delete(b"")
        } else {
            e.put(b"", if i % 2 == 0 { b"" } else { b"v" })
        }
        .unwrap();
        assert_eq!(seq.as_u64(), i);
        drop(e);
        let e = Engine::open_or_recover(&p, Limits::default()).unwrap();
        assert_eq!(e.last_sequence().as_u64(), i);
        assert_eq!(
            e.get(b"").unwrap(),
            if i % 3 == 0 {
                None
            } else if i % 2 == 0 {
                Some(vec![])
            } else {
                Some(b"v".to_vec())
            }
        );
    }
    fs::remove_dir_all(p).unwrap();
}
#[test]
fn ten_thousand_deterministic_operations_match_history_oracle() {
    let p = dir("oracle");
    let mut state = 0x5eed03u64;
    let mut oracle = BTreeMap::<Vec<u8>, Vec<u8>>::new();
    let mut e = Engine::open_or_recover(&p, Limits::default()).unwrap();
    for i in 1..=10_000 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let key = (state % 97).to_be_bytes().to_vec();
        let seq = if state.is_multiple_of(5) {
            oracle.remove(&key);
            e.delete(&key)
        } else {
            let v = state.to_be_bytes().to_vec();
            oracle.insert(key.clone(), v.clone());
            e.put(&key, &v)
        }
        .unwrap();
        assert_eq!(seq.as_u64(), i);
        assert_eq!(e.get(&key).unwrap(), oracle.get(&key).cloned());
        if i % 250 == 0 {
            drop(e);
            e = Engine::open_or_recover(&p, Limits::default()).unwrap();
            assert_eq!(
                e.live_iter()
                    .unwrap()
                    .map(|(k, v)| (k.to_vec(), v.to_vec()))
                    .collect::<BTreeMap<_, _>>(),
                oracle
            );
            assert_eq!(e.last_sequence().as_u64(), i);
        }
    }
    assert!(e.recovery().max_frame_bytes <= stratum_format::MAX_RECORD_BYTES);
    drop(e);
    fs::remove_dir_all(p).unwrap();
}

#[test]
fn maximum_frame_is_bounded_and_tighter_recovery_limits_are_fatal() {
    let p = dir("max-frame");
    let key = vec![1; stratum_format::MAX_KEY_BYTES];
    let value = vec![2; stratum_format::MAX_VALUE_BYTES];
    let mut e = Engine::open_or_recover(&p, Limits::default()).unwrap();
    e.put(&key, &value).unwrap();
    drop(e);
    let e = Engine::open_or_recover(&p, Limits::default()).unwrap();
    assert_eq!(e.get(&key).unwrap(), Some(value));
    assert_eq!(
        e.recovery().max_frame_bytes,
        stratum_format::OVERHEAD_BYTES
            + stratum_format::MAX_KEY_BYTES
            + stratum_format::MAX_VALUE_BYTES
    );
    drop(e);
    let before = fs::metadata(p.join("data.wal")).unwrap().len();
    assert!(matches!(
        Engine::open_or_recover(
            &p,
            Limits {
                max_value_bytes: 1,
                ..Limits::default()
            }
        ),
        Err(Error::Replay { .. })
    ));
    assert_eq!(fs::metadata(p.join("data.wal")).unwrap().len(), before);
    fs::remove_dir_all(p).unwrap();
    let invalid = dir("invalid-limits");
    assert!(matches!(
        Engine::open_or_recover(
            &invalid,
            Limits {
                max_key_bytes: stratum_format::MAX_KEY_BYTES + 1,
                ..Limits::default()
            }
        ),
        Err(Error::InvalidLimits)
    ));
    assert!(!invalid.join("data.wal").exists());
    fs::remove_dir_all(invalid).unwrap();
}
