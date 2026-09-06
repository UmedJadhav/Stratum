use std::{
    cell::RefCell,
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
    rc::Rc,
};
use stratum_format::{Codec, RecordRef};
use stratum_storage::Limits;
use stratum_wal::{Engine, Error, Stage, WalIo};
#[derive(Default)]
struct State {
    data: Cursor<Vec<u8>>,
    durable: Vec<u8>,
    writes: usize,
    syncs: usize,
    max_write: usize,
    interrupt_write: bool,
    zero_write: bool,
    fail_after: Option<usize>,
    fail_sync: bool,
    fail_read: bool,
    interrupt_read: bool,
    fail_truncate: bool,
    fail_seek: bool,
    read_bytes: usize,
    fail_read_after: Option<usize>,
}
#[derive(Clone, Default)]
struct Io(Rc<RefCell<State>>);
impl Read for Io {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let mut s = self.0.borrow_mut();
        if s.interrupt_read {
            s.interrupt_read = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        if s.fail_read || s.fail_read_after.is_some_and(|n| s.read_bytes >= n) {
            return Err(io::Error::other("injected read failure"));
        }
        let n = out.len().min(3);
        let got = s.data.read(&mut out[..n])?;
        s.read_bytes += got;
        Ok(got)
    }
}
impl Write for Io {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut s = self.0.borrow_mut();
        s.writes += 1;
        if s.interrupt_write {
            s.interrupt_write = false;
            return Err(io::ErrorKind::Interrupted.into());
        }
        if s.zero_write {
            return Ok(0);
        }
        if s.fail_after.is_some_and(|n| s.data.position() >= n as u64) {
            return Err(io::Error::other("injected partial append failure"));
        }
        let mut n = if s.max_write == 0 {
            bytes.len()
        } else {
            bytes.len().min(s.max_write)
        };
        if let Some(end) = s.fail_after {
            n = n.min(end - s.data.position() as usize);
        }
        s.data.write(&bytes[..n])
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Seek for Io {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        if self.0.borrow().fail_seek {
            return Err(io::Error::other("injected seek failure"));
        }
        self.0.borrow_mut().data.seek(pos)
    }
}
impl WalIo for Io {
    fn sync_all(&mut self) -> io::Result<()> {
        let mut s = self.0.borrow_mut();
        s.syncs += 1;
        if s.fail_sync {
            return Err(io::Error::other("injected sync failure"));
        }
        s.durable = s.data.get_ref().clone();
        Ok(())
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        let mut s = self.0.borrow_mut();
        if s.fail_truncate {
            return Err(io::Error::other("injected truncate failure"));
        }
        s.data.get_mut().truncate(len as usize);
        Ok(())
    }
}
#[test]
fn short_interrupted_write_and_read_retry_without_duplicate_bytes() {
    let io = Io::default();
    io.0.borrow_mut().max_write = 2;
    io.0.borrow_mut().interrupt_write = true;
    let mut e = Engine::recover_exclusive(io.clone(), Limits::default()).unwrap();
    e.put(b"a", b"value").unwrap();
    assert!(io.0.borrow().writes > 10);
    assert_eq!(
        io.0.borrow().durable,
        Codec::default()
            .encode(RecordRef {
                sequence: 1,
                key: b"a",
                value: Some(b"value")
            })
            .unwrap()
    );
    drop(e);
    io.0.borrow_mut().interrupt_read = true;
    let e = Engine::recover_exclusive(io, Limits::default()).unwrap();
    assert_eq!(e.get(b"a").unwrap(), Some(b"value".to_vec()));
}
#[test]
fn zero_partial_and_sync_errors_poison_without_publication() {
    for mode in 0..3 {
        let io = Io::default();
        let mut e = Engine::recover_exclusive(io.clone(), Limits::default()).unwrap();
        e.put(b"a", b"old").unwrap();
        let prefix = io.0.borrow().data.get_ref().len();
        match mode {
            0 => io.0.borrow_mut().zero_write = true,
            1 => io.0.borrow_mut().fail_after = Some(prefix + 7),
            _ => io.0.borrow_mut().fail_sync = true,
        }
        assert!(matches!(
            e.put(b"a", b"new"),
            Err(Error::Indeterminate { .. })
        ));
        assert_eq!(e.last_sequence().as_u64(), 1);
        assert!(e.is_poisoned());
        let writes = io.0.borrow().writes;
        assert!(matches!(e.put(b"b", b"v"), Err(Error::Poisoned)));
        assert!(matches!(e.get(b"a"), Err(Error::Poisoned)));
        assert!(matches!(e.live_iter(), Err(Error::Poisoned)));
        assert!(matches!(e.iter(), Err(Error::Poisoned)));
        assert_eq!(io.0.borrow().writes, writes);
        drop(e);
        {
            let mut s = io.0.borrow_mut();
            s.zero_write = false;
            s.fail_after = None;
            s.fail_sync = false;
        }
        let mut e = Engine::recover_exclusive(io, Limits::default()).unwrap();
        assert_eq!(
            e.get(b"a").unwrap(),
            Some(if mode == 2 { b"new" } else { b"old" }.to_vec())
        );
        assert_eq!(
            e.put(b"b", b"v").unwrap().as_u64(),
            if mode == 2 { 3 } else { 2 }
        );
    }
}
#[test]
fn admission_failure_never_invokes_write_sync_or_hook() {
    let io = Io::default();
    let limits = Limits {
        max_key_bytes: 2,
        max_value_bytes: 2,
        max_entries: 1,
        max_payload_bytes: 20,
    };
    let mut e = Engine::recover_exclusive(io.clone(), limits).unwrap();
    e.put(b"a", b"v").unwrap();
    let before = (io.0.borrow().writes, io.0.borrow().syncs);
    for (key, value) in [
        (&b"abc"[..], Some(&b"v"[..])),
        (b"a", Some(b"abc")),
        (b"b", None),
    ] {
        assert!(matches!(
            e.mutate_observed(key, value, |_| panic!("rejected operation reached hook")),
            Err(Error::Admission(_))
        ));
        assert_eq!((io.0.borrow().writes, io.0.borrow().syncs), before);
        assert!(!e.is_poisoned());
    }
    assert_eq!(e.last_sequence().as_u64(), 1);
}
#[test]
fn failures_during_startup_do_not_become_empty_success() {
    for mode in 0..5 {
        let io = Io::default();
        let bytes = Codec::default()
            .encode(RecordRef {
                sequence: 1,
                key: b"a",
                value: Some(b"value"),
            })
            .unwrap();
        {
            let mut s = io.0.borrow_mut();
            s.data = Cursor::new(bytes.clone());
            match mode {
                0 => s.fail_read = true,
                1 => s.fail_read_after = Some(32),
                2 => s.fail_sync = true,
                3 => s.fail_seek = true,
                _ => {
                    s.data.get_mut().push(1);
                    s.fail_truncate = true;
                }
            }
        }
        assert!(matches!(
            Engine::recover_exclusive(io.clone(), Limits::default()),
            Err(Error::Io { .. })
        ));
        assert_eq!(&io.0.borrow().data.get_ref()[..bytes.len()], bytes);
    }
}
#[test]
fn stages_are_ordered_and_hook_unwind_cannot_reenable_writer() {
    let io = Io::default();
    let mut e = Engine::recover_exclusive(io.clone(), Limits::default()).unwrap();
    let mut stages = vec![];
    e.mutate_observed(b"a", Some(b"v"), |s| stages.push(s))
        .unwrap();
    assert_eq!(
        stages,
        [
            Stage::Prepared,
            Stage::AppendStart,
            Stage::AppendComplete,
            Stage::SyncStart,
            Stage::SyncComplete,
            Stage::PublishStart,
            Stage::Published
        ]
    );
    for stage in stages {
        let io = Io::default();
        let mut e = Engine::recover_exclusive(io, Limits::default()).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            e.mutate_observed(b"a", Some(b"v"), |s| {
                if s == stage {
                    panic!("injected hook unwind");
                }
            })
        }));
        assert!(result.is_err());
        assert!(e.is_poisoned());
    }
}

#[test]
fn payload_rejection_does_not_append_or_consume_sequence() {
    let io = Io::default();
    let mut e = Engine::recover_exclusive(
        io.clone(),
        Limits {
            max_payload_bytes: 18,
            ..Limits::default()
        },
    )
    .unwrap();
    e.put(b"a", b"v").unwrap();
    let before = io.0.borrow().data.get_ref().clone();
    assert!(matches!(
        e.put(b"a", b"vv"),
        Err(Error::Admission(
            stratum_storage::Error::PayloadLimit { .. }
        ))
    ));
    assert_eq!(io.0.borrow().data.get_ref(), &before);
    assert_eq!(e.last_sequence().as_u64(), 1);
    assert_eq!(e.get(b"a").unwrap(), Some(b"v".to_vec()));
}
