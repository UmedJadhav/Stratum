use stratum_storage::{Limits, ReplayError, Store};
#[test]
fn cancelled_prepare_and_rejections_leave_state_unchanged() {
    let mut s = Store::new(Limits::default());
    s.put(b"k", b"old").unwrap();
    let usage = s.usage();
    {
        let p = s.prepare(b"k", Some(b"new")).unwrap();
        assert_eq!(p.sequence().as_u64(), 2);
    }
    assert_eq!(s.get(b"k").unwrap(), Some(b"old".to_vec()));
    assert_eq!(s.usage(), usage);
    assert_eq!(s.last_sequence().as_u64(), 1);
    assert!(s.prepare(&[0; 4097], None).is_err());
    assert_eq!(s.last_sequence().as_u64(), 1);
    let p = s.prepare(b"k", None).unwrap();
    assert_eq!(p.key(), b"k");
    assert_eq!(p.value(), None);
    assert_eq!(p.commit().as_u64(), 2);
    assert_eq!(s.get(b"k").unwrap(), None);
}
#[test]
fn replay_retains_original_sequence_and_rejects_stale() {
    let mut s = Store::new(Limits::default());
    for sequence in [0, 0] {
        assert!(matches!(
            s.replay(sequence, b"a", None),
            Err(ReplayError::InvalidSequence { .. })
        ));
    }
    s.replay(7, b"a", Some(b"v")).unwrap();
    for sequence in [0, 1, 7] {
        assert!(matches!(
            s.replay(sequence, b"a", None),
            Err(ReplayError::InvalidSequence { .. })
        ));
    }
    assert_eq!(s.get(b"a").unwrap(), Some(b"v".to_vec()));
    assert_eq!(s.put(b"b", b"v").unwrap().as_u64(), 8);
    s.replay(u64::MAX, b"a", None).unwrap();
    assert!(s.put(b"a", b"v").is_err());
}
