use std::{
    collections::VecDeque,
    io::{self, Cursor, Read},
    time::Duration,
};
use stratum_direct_wal::*;
use stratum_format::{Codec, RecordRef};
#[derive(Clone, Debug)]
enum Fault {
    Interrupted,
    Short(usize),
    Zero,
    Space,
}
#[derive(Clone)]
struct Fake {
    data: Cursor<Vec<u8>>,
    a: Alignment,
    faults: VecDeque<Fault>,
    syncs: usize,
    sync_fail: bool,
    sync_interrupt: bool,
    calls: Vec<(usize, u64, usize)>,
    durable: Vec<u8>,
}
impl Fake {
    fn new(memory: usize, offset: usize) -> Self {
        Self {
            data: Cursor::new(vec![]),
            a: Alignment::new(memory, offset).unwrap(),
            faults: VecDeque::new(),
            syncs: 0,
            sync_fail: false,
            sync_interrupt: false,
            calls: vec![],
            durable: vec![],
        }
    }
}
impl Read for Fake {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.data.read(b)
    }
}
impl Backend for Fake {
    fn alignment(&self) -> Alignment {
        self.a
    }
    fn write_at(&mut self, b: &[u8], o: u64) -> io::Result<usize> {
        self.calls.push((b.as_ptr() as usize, o, b.len()));
        assert!((b.as_ptr() as usize).is_multiple_of(self.a.memory()));
        assert!(o.is_multiple_of(self.a.offset() as u64));
        assert!(b.len().is_multiple_of(self.a.offset()));
        let n = match self.faults.pop_front() {
            Some(Fault::Interrupted) => return Err(io::ErrorKind::Interrupted.into()),
            Some(Fault::Zero) => return Ok(0),
            Some(Fault::Space) => return Err(io::Error::from_raw_os_error(28)),
            Some(Fault::Short(n)) => n.min(b.len()),
            None => b.len(),
        };
        let end = o as usize + n;
        self.data.get_mut().resize(end, 0);
        self.data.get_mut()[o as usize..end].copy_from_slice(&b[..n]);
        Ok(n)
    }
    fn sync(&mut self) -> io::Result<()> {
        self.syncs += 1;
        if self.syncs > 1 && self.sync_interrupt {
            self.sync_interrupt = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        if self.syncs > 1 && self.sync_fail {
            return Err(io::Error::other("sync failure"));
        }
        self.durable = self.data.get_ref().clone();
        Ok(())
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.data.get_mut().truncate(len as usize);
        Ok(())
    }
}
fn config() -> Config {
    Config {
        bytes: 65536,
        records: 1024,
        delay: Duration::from_millis(10),
        max_pending_bytes: 1024 * 1024,
    }
}
fn record(s: u64, size: usize) -> Vec<u8> {
    Codec::default()
        .encode(RecordRef {
            sequence: s,
            key: b"k",
            value: Some(&vec![s as u8; size - 37]),
        })
        .unwrap()
}
fn empty(f: Fake) -> Writer<Fake> {
    Writer::open(f, config(), |_| Ok(())).unwrap()
}
fn recovered(data: &[u8]) -> (Recovery, Vec<(u64, Vec<u8>)>) {
    let mut v = vec![];
    let r = inspect(&mut Cursor::new(data), |r| {
        v.push((r.sequence, r.value.unwrap().to_vec()));
        Ok(())
    })
    .unwrap();
    (r, v)
}
#[test]
fn sector_boundaries_repeated_and_accounted() {
    for size in [4095, 4096, 4097, 8192, 16384, 4096 - OVERHEAD] {
        let mut w = empty(Fake::new(4096, 4096));
        for s in 1..=8 {
            w.admit(record(s, size), Duration::ZERO).unwrap();
            assert_eq!(w.flush().unwrap(), Some(Ack { first: s, last: s }));
        }
        let m = w.metrics();
        let expected = (size + OVERHEAD).div_ceil(4096) * 4096;
        assert_eq!(m.write_calls, 8);
        assert_eq!(m.sync_calls, 8);
        assert_eq!(m.submitted_bytes, 8 * expected as u64);
        assert_eq!(m.completed_bytes, m.submitted_bytes);
        assert_eq!(m.padding_bytes, 8 * (expected - size - OVERHEAD) as u64);
        for (i, (_, offset, len)) in w.backend().calls.iter().enumerate() {
            assert_eq!(*offset, (i * expected) as u64);
            assert_eq!(*len, expected);
        }
        let (r, v) = recovered(&w.backend().durable);
        assert_eq!(r.last_sequence, 8);
        assert_eq!(r.logical_bytes, 8 * size as u64);
        assert_eq!(v.len(), 8);
    }
}
#[test]
fn many_small_and_timer_shutdown() {
    let mut w = empty(Fake::new(512, 512));
    for s in 1..=1000 {
        w.admit(record(s, 37), Duration::from_millis(1)).unwrap();
    }
    assert_eq!(w.tick(Duration::from_millis(10)).unwrap(), None);
    assert_eq!(w.metrics().durable_sequence, 0);
    assert_eq!(
        w.tick(Duration::from_millis(11)).unwrap(),
        Some(Ack {
            first: 1,
            last: 1000
        })
    );
    w.admit(record(1001, 37), Duration::from_millis(12))
        .unwrap();
    assert_eq!(w.shutdown().unwrap().unwrap().last, 1001);
    assert!(
        w.admit(record(1002, 37), Duration::from_millis(13))
            .is_err()
    );
    assert_eq!(recovered(&w.backend().durable).1.len(), 1001);
}
#[test]
fn byte_and_record_thresholds_and_clock_regression() {
    for cfg in [
        Config {
            bytes: 37,
            ..config()
        },
        Config {
            records: 1,
            ..config()
        },
    ] {
        let mut w = Writer::open(Fake::new(512, 512), cfg, |_| Ok(())).unwrap();
        w.admit(record(1, 37), Duration::from_secs(1)).unwrap();
        assert!(w.tick(Duration::ZERO).is_err());
        assert_eq!(w.tick(Duration::from_secs(1)).unwrap().unwrap().last, 1);
    }
}
#[test]
fn all_torn_prefixes_preserve_previous_group() {
    let mut w = empty(Fake::new(512, 512));
    w.admit(record(1, 100), Duration::ZERO).unwrap();
    w.flush().unwrap();
    let prefix = w.backend().durable.clone();
    w.admit(record(2, 700), Duration::ZERO).unwrap();
    w.flush().unwrap();
    let all = &w.backend().durable;
    for end in prefix.len()..all.len() {
        let (r, v) = recovered(&all[..end]);
        assert_eq!(r.last_sequence, 1);
        assert_eq!(r.physical_bytes, prefix.len() as u64);
        assert_eq!(v.len(), 1);
    }
    assert_eq!(recovered(all).0.last_sequence, 2);
}
#[test]
fn every_byte_corruption_is_fatal_including_padding() {
    let mut w = empty(Fake::new(512, 512));
    for s in 1..=2 {
        w.admit(record(s, 100), Duration::ZERO).unwrap();
        w.flush().unwrap();
    }
    let bytes = &w.backend().durable;
    for pos in 0..bytes.len() {
        let mut bad = bytes.clone();
        bad[pos] ^= 1;
        assert!(
            inspect(&mut Cursor::new(bad), |_| Ok(())).is_err(),
            "byte {pos}"
        );
    }
}
#[test]
fn interrupted_and_aligned_short_retry_preserve_alignment() {
    let mut f = Fake::new(512, 512);
    f.faults = VecDeque::from([Fault::Interrupted, Fault::Short(512)]);
    f.sync_interrupt = true;
    let mut w = empty(f);
    w.admit(record(1, 1500), Duration::ZERO).unwrap();
    w.flush().unwrap();
    assert_eq!(w.metrics().write_calls, 3);
    assert_eq!(w.metrics().sync_calls, 2);
    assert_eq!(w.metrics().submitted_bytes, 2048 + 2048 + 1536);
    assert_eq!(w.metrics().durable_sequence, 1);
    assert_eq!(recovered(&w.backend().durable).0.last_sequence, 1);
}
#[test]
fn submitted_errors_are_indeterminate_poisoned_and_retain_original() {
    for fault in [Fault::Short(1), Fault::Zero, Fault::Space] {
        let mut f = Fake::new(512, 512);
        f.faults.push_back(fault);
        let mut w = empty(f);
        let record = record(1, 700);
        let ptr = record.as_ptr();
        w.admit(record, Duration::ZERO).unwrap();
        assert!(matches!(w.flush(), Err(Error::Indeterminate(_))));
        assert!(w.is_poisoned());
        assert_eq!(w.pending()[0].as_ptr(), ptr);
        assert_eq!(w.metrics().durable_sequence, 0);
        assert_eq!(w.metrics().completed_sequence, 0);
        assert_eq!(w.metrics().submitted_sequence, 1);
        assert_eq!(w.backend().calls.len(), 1);
        assert_eq!(w.metrics().sync_calls, 0);
        assert!(matches!(w.flush(), Err(Error::Poisoned)));
        assert!(w.admit(crate::record(2, 37), Duration::ZERO).is_err());
    }
}
#[test]
fn failed_sync_has_completed_but_no_durable_prefix() {
    let mut f = Fake::new(512, 512);
    f.sync_fail = true;
    let mut w = empty(f);
    w.admit(record(1, 80), Duration::ZERO).unwrap();
    w.admit(record(2, 80), Duration::ZERO).unwrap();
    assert!(matches!(w.flush(), Err(Error::Indeterminate(_))));
    assert_eq!(w.metrics().completed_sequence, 2);
    assert_eq!(w.metrics().durable_sequence, 0);
    assert_eq!(w.pending().len(), 2);
    assert!(w.backend().durable.is_empty());
    // A failed barrier does not prove absence: the complete page-cache image can replay.
    assert_eq!(recovered(w.backend().data.get_ref()).0.last_sequence, 2);
}
#[test]
fn rejected_admission_is_definite_and_returns_allocation() {
    let mut w = empty(Fake::new(512, 512));
    let record = record(2, 37);
    let ptr = record.as_ptr();
    let e = w.admit(record, Duration::ZERO).unwrap_err();
    assert_eq!(e.record.as_ptr(), ptr);
    assert!(!w.is_poisoned());
    assert_eq!(w.metrics().write_calls, 0);
    w.admit(crate::record(1, 37), Duration::ZERO).unwrap();
    w.flush().unwrap();
}
#[test]
fn buffered_and_direct_fake_have_identical_ledger_and_history() {
    let mut buffered = empty(Fake::new(1, 512));
    let mut direct = empty(Fake::new(512, 512));
    let mut ledger = vec![];
    for sequence in 1..=500 {
        for w in [&mut buffered, &mut direct] {
            w.admit(record(sequence, 50), Duration::ZERO).unwrap();
        }
        if sequence % 7 == 0 {
            let ack = buffered.flush().unwrap();
            assert_eq!(ack, direct.flush().unwrap());
            ledger.push(ack.unwrap());
        }
    }
    assert_eq!(buffered.shutdown().unwrap(), direct.shutdown().unwrap());
    assert_eq!(buffered.metrics(), direct.metrics());
    assert_eq!(buffered.backend().durable, direct.backend().durable);
    assert_eq!(recovered(&direct.backend().durable).0.last_sequence, 500);
    assert_eq!(ledger[0], Ack { first: 1, last: 7 });
}
#[test]
fn reopen_truncates_only_torn_tail_and_appends_fresh() {
    let mut w = empty(Fake::new(512, 512));
    w.admit(record(1, 100), Duration::ZERO).unwrap();
    w.flush().unwrap();
    let mut f = w.backend().clone();
    f.data.get_mut().extend_from_slice(b"STGR");
    f.data.set_position(0);
    drop(w);
    let mut w = empty(f);
    assert_eq!(w.recovery().torn_tail_bytes, 4);
    w.admit(record(2, 80), Duration::ZERO).unwrap();
    w.flush().unwrap();
    assert_eq!(recovered(&w.backend().durable).0.last_sequence, 2);
    assert_eq!(w.backend().calls.last().unwrap().1, 512);
}
#[test]
fn observer_panic_poisoning_and_no_drop_flush() {
    let mut w = empty(Fake::new(512, 512));
    w.admit(record(1, 50), Duration::ZERO).unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || w.flush_observed(|_| panic!("stop"))
        ))
        .is_err()
    );
    assert!(w.is_poisoned());
    assert_eq!(w.metrics().write_calls, 0);
    let mut w = empty(Fake::new(512, 512));
    w.admit(record(1, 50), Duration::ZERO).unwrap();
    assert_eq!(w.backend().data.get_ref().len(), 0);
    drop(w);
}
#[test]
fn invalid_layout_and_bounded_recovery() {
    assert!(Aligned::new(0, 512).is_err());
    assert!(Aligned::new(512, 3).is_err());
    assert!(Aligned::new(MAX_GROUP + 1, 512).is_err());
    for alignment in [1, 8, 512, 4096, 65536] {
        let mut b = Aligned::new(8192, alignment).unwrap();
        assert_eq!(b.bytes().as_ptr() as usize % alignment, 0);
        assert!(b.bytes().iter().all(|&v| v == 0));
        b.bytes_mut()[8191] = 42;
        assert_eq!(b.bytes()[8191], 42);
    }
    let mut w = empty(Fake::new(512, 512));
    for s in 1..=100 {
        w.admit(record(s, 37), Duration::ZERO).unwrap();
        w.flush().unwrap();
    }
    assert_eq!(recovered(&w.backend().durable).0.max_buffer_bytes, 512);
}
#[test]
fn spare_capacity_cannot_bypass_resource_admission() {
    let mut w = empty(Fake::new(512, 512));
    let mut r = record(1, 37);
    r.reserve_exact(config().max_pending_bytes + 1);
    assert!(w.admit(r, Duration::ZERO).is_err());
    assert_eq!(w.metrics().submitted_bytes, 0);
}
#[test]
fn valid_header_checksum_cannot_authorize_unbounded_allocation() {
    let mut w = empty(Fake::new(512, 512));
    w.admit(record(1, 37), Duration::ZERO).unwrap();
    w.flush().unwrap();
    for (offset, value) in [(8, u32::MAX), (12, u32::MAX), (16, u32::MAX), (20, 3)] {
        let mut bytes = w.backend().durable.clone();
        bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        let crc = stratum_format::crc32(&bytes[..60]);
        bytes[60..64].copy_from_slice(&crc.to_le_bytes());
        assert!(
            inspect(&mut Cursor::new(bytes), |_| panic!(
                "must not visit invalid group"
            ))
            .is_err()
        );
    }
}
#[test]
fn recovery_retries_interrupted_reads_and_propagates_errors() {
    struct Reader {
        source: Cursor<Vec<u8>>,
        interrupt: bool,
        error: bool,
    }
    impl Read for Reader {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            if self.interrupt {
                self.interrupt = false;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.error {
                return Err(io::Error::other("read failure"));
            }
            let n = b.len().min(7);
            self.source.read(&mut b[..n])
        }
    }
    let mut w = empty(Fake::new(512, 512));
    w.admit(record(1, 37), Duration::ZERO).unwrap();
    w.flush().unwrap();
    let mut reader = Reader {
        source: Cursor::new(w.backend().durable.clone()),
        interrupt: true,
        error: false,
    };
    assert_eq!(inspect(&mut reader, |_| Ok(())).unwrap().last_sequence, 1);
    reader.error = true;
    assert!(matches!(
        inspect(&mut reader, |_| Ok(())),
        Err(Error::Io(_))
    ));
}
#[test]
fn counterexample_rewriting_exact_fill_destroys_old_ack() {
    let mut w = empty(Fake::new(4096, 4096));
    w.admit(record(1, 4096 - OVERHEAD), Duration::ZERO).unwrap();
    assert_eq!(w.flush().unwrap().unwrap().last, 1);
    let acknowledged = w.backend().durable.clone();
    assert_eq!(acknowledged.len(), 4096);
    // Deliberately broken tail arithmetic retains the previous sector at exact fill.
    let new_tail = 4096usize;
    let write_end = new_tail.next_multiple_of(4096);
    let wrong_offset = (write_end / 4096 - 1) * 4096;
    assert_eq!(wrong_offset, 0);
    let mut torn_rewrite = acknowledged.clone();
    torn_rewrite[wrong_offset] = 0;
    assert!(inspect(&mut Cursor::new(torn_rewrite), |_| Ok(())).is_err());
    // Real implementation instead submits the next group at 4096 and preserves bytes.
    w.admit(record(2, 37), Duration::ZERO).unwrap();
    w.flush().unwrap();
    assert_eq!(&w.backend().durable[..4096], acknowledged);
    assert_eq!(w.backend().calls[1].1, 4096);
}
