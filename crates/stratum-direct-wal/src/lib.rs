//! Append-only aligned groups with one synchronous durability state machine.
//! Admission is not acknowledgment. Only a successful flush returns a durable prefix.
#![deny(unsafe_code)]
#[allow(unsafe_code)]
mod aligned;
mod file;
mod format;
pub use aligned::Aligned;
pub use file::{FileBackend, Mode};
pub use format::{OVERHEAD, Recovery, inspect};
use std::{fmt, io, time::Duration};
use stratum_format::{Codec, Decode};
pub const MAX_GROUP: usize = 8 * 1024 * 1024;
#[derive(Debug)]
pub enum Error {
    Invalid(&'static str),
    Allocation,
    Io(io::Error),
    Unsupported(&'static str),
    Poisoned,
    Indeterminate(io::Error),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "group WAL: {self:?}")
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) | Self::Indeterminate(e) => Some(e),
            _ => None,
        }
    }
}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Alignment {
    memory: usize,
    offset: usize,
}
impl Alignment {
    pub fn new(memory: usize, offset: usize) -> Result<Self, Error> {
        if !memory.is_power_of_two()
            || !offset.is_power_of_two()
            || memory > MAX_GROUP
            || offset > MAX_GROUP
        {
            return Err(Error::Invalid("alignment"));
        }
        Ok(Self { memory, offset })
    }
    pub fn memory(self) -> usize {
        self.memory
    }
    pub fn offset(self) -> usize {
        self.offset
    }
}
/// Synchronous adapter contract: reads start at zero; exclusive ownership; no append
/// side effects outside write_at; sync covers all completed writes. No retained slices.
/// FileBackend implements real ownership. Custom adapters are for controlled harnesses.
pub trait Backend: io::Read {
    fn alignment(&self) -> Alignment;
    fn write_at(&mut self, bytes: &[u8], offset: u64) -> io::Result<usize>;
    fn sync(&mut self) -> io::Result<()>;
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}
#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub bytes: usize,
    pub records: usize,
    pub delay: Duration,
    pub max_pending_bytes: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            bytes: 64 * 1024,
            records: 128,
            delay: Duration::from_millis(2),
            max_pending_bytes: 4 * 1024 * 1024,
        }
    }
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Metrics {
    pub admitted: u64,
    pub rejected: u64,
    pub write_calls: u64,
    pub sync_calls: u64,
    pub submitted_bytes: u64,
    pub completed_bytes: u64,
    pub padding_bytes: u64,
    pub submitted_sequence: u64,
    pub completed_sequence: u64,
    pub durable_sequence: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    BeforeSubmit,
    WriteComplete,
    BeforeSync,
    AfterSync,
    PrefixPublished,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ack {
    pub first: u64,
    pub last: u64,
}
/// Definite admission failure returns the caller's exact original allocation.
#[derive(Debug)]
pub struct Rejected {
    pub error: Error,
    pub record: Vec<u8>,
}
pub struct Writer<B> {
    backend: B,
    config: Config,
    pending: Vec<Vec<u8>>,
    bytes: usize,
    retained_capacity: usize,
    since: Option<Duration>,
    last_clock: Duration,
    recovery: Recovery,
    metrics: Metrics,
    poisoned: bool,
    closed: bool,
}
impl<B: Backend> Writer<B> {
    pub fn open(
        mut backend: B,
        config: Config,
        visit: impl FnMut(stratum_format::RecordRef<'_>) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let a = backend.alignment();
        if config.records == 0
            || config.records > MAX_GROUP / stratum_format::OVERHEAD_BYTES
            || config.bytes == 0
            || config.bytes > config.max_pending_bytes
            || format::padded(
                config
                    .max_pending_bytes
                    .checked_add(OVERHEAD)
                    .ok_or(Error::Invalid("config overflow"))?,
                a.offset,
            )
            .is_err()
        {
            return Err(Error::Invalid("config"));
        }
        let recovery = inspect(&mut backend, visit)?;
        if !recovery.physical_bytes.is_multiple_of(a.offset as u64) {
            return Err(Error::Invalid("reopen alignment"));
        }
        if recovery.torn_tail_bytes > 0 {
            backend.truncate(recovery.physical_bytes)?;
        }
        backend.sync()?;
        let metrics = Metrics {
            durable_sequence: recovery.last_sequence,
            submitted_sequence: recovery.last_sequence,
            completed_sequence: recovery.last_sequence,
            ..Metrics::default()
        };
        Ok(Self {
            backend,
            config,
            pending: Vec::new(),
            bytes: 0,
            retained_capacity: 0,
            since: None,
            last_clock: Duration::ZERO,
            recovery,
            metrics,
            poisoned: false,
            closed: false,
        })
    }
    pub fn admit(&mut self, record: Vec<u8>, now: Duration) -> Result<(), Rejected> {
        let result = self.check_admission(&record, record.capacity(), now);
        if let Err(error) = result {
            self.metrics.rejected += 1;
            return Err(Rejected { error, record });
        }
        if self.pending.try_reserve_exact(1).is_err() {
            self.metrics.rejected += 1;
            return Err(Rejected {
                error: Error::Allocation,
                record,
            });
        }
        self.retained_capacity += record.capacity();
        self.bytes += record.len();
        self.pending.push(record);
        self.since.get_or_insert(now);
        self.last_clock = now;
        self.metrics.admitted += 1;
        Ok(())
    }
    fn check_admission(&self, record: &[u8], capacity: usize, now: Duration) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if self.closed {
            return Err(Error::Invalid("closed"));
        }
        if now < self.last_clock {
            return Err(Error::Invalid("clock regression"));
        }
        if self.pending.len() >= self.config.records
            || capacity
                > self
                    .config
                    .max_pending_bytes
                    .saturating_sub(self.retained_capacity)
        {
            return Err(Error::Invalid("pending full; flush first"));
        }
        let next = self
            .metrics
            .durable_sequence
            .checked_add(self.pending.len() as u64)
            .and_then(|v| v.checked_add(1));
        match Codec::default().decode(record) {
            Decode::Complete {
                record: r,
                consumed,
            } if consumed == record.len() && Some(r.sequence) == next => Ok(()),
            _ => Err(Error::Invalid("record or sequence")),
        }
    }
    /// Caller drives an event loop using monotonic elapsed time; no hidden timer thread.
    pub fn tick(&mut self, now: Duration) -> Result<Option<Ack>, Error> {
        if now < self.last_clock {
            return Err(Error::Invalid("clock regression"));
        }
        self.last_clock = now;
        if self.bytes >= self.config.bytes
            || self.pending.len() >= self.config.records
            || self.since.is_some_and(|t| now - t >= self.config.delay)
        {
            self.flush()
        } else if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(None)
        }
    }
    pub fn flush(&mut self) -> Result<Option<Ack>, Error> {
        self.flush_observed(|_| {})
    }
    pub fn flush_observed(&mut self, mut observe: impl FnMut(Stage)) -> Result<Option<Ack>, Error> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if self.pending.is_empty() {
            return Ok(None);
        }
        let first = self
            .metrics
            .durable_sequence
            .checked_add(1)
            .ok_or(Error::Invalid("sequence exhausted"))?;
        let last = self
            .metrics
            .durable_sequence
            .checked_add(self.pending.len() as u64)
            .ok_or(Error::Invalid("sequence exhausted"))?;
        let a = self.backend.alignment();
        let group = format::encode(
            &self.pending,
            a,
            self.recovery.physical_bytes,
            self.recovery.logical_bytes,
            first,
        )?;
        let new_physical = self
            .recovery
            .physical_bytes
            .checked_add(group.bytes().len() as u64)
            .ok_or(Error::Invalid("physical overflow"))?;
        let new_logical = self
            .recovery
            .logical_bytes
            .checked_add(self.bytes as u64)
            .ok_or(Error::Invalid("logical overflow"))?;
        // Set before any callback or syscall: unwind cannot leave a usable uncertain owner.
        self.poisoned = true;
        observe(Stage::BeforeSubmit);
        self.metrics.submitted_sequence = last;
        self.metrics.padding_bytes += (group.bytes().len() - OVERHEAD - self.bytes) as u64;
        let mut done = 0;
        while done < group.bytes().len() {
            let suffix = &group.bytes()[done..];
            let offset = self.recovery.physical_bytes + done as u64;
            if !(suffix.as_ptr() as usize).is_multiple_of(a.memory)
                || !offset.is_multiple_of(a.offset as u64)
                || !suffix.len().is_multiple_of(a.offset)
            {
                return Err(Error::Indeterminate(io::Error::other(
                    "unaligned short-write suffix; poisoned",
                )));
            }
            self.metrics.write_calls += 1;
            self.metrics.submitted_bytes += suffix.len() as u64;
            match self.backend.write_at(suffix, offset) {
                Ok(0) => return Err(Error::Indeterminate(io::ErrorKind::WriteZero.into())),
                Ok(n) if n <= suffix.len() => {
                    done += n;
                    self.metrics.completed_bytes += n as u64;
                }
                Ok(_) => {
                    return Err(Error::Indeterminate(io::Error::other(
                        "invalid completion length",
                    )));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(Error::Indeterminate(e)),
            }
        }
        self.metrics.completed_sequence = last;
        observe(Stage::WriteComplete);
        observe(Stage::BeforeSync);
        loop {
            self.metrics.sync_calls += 1;
            match self.backend.sync() {
                Ok(()) => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(Error::Indeterminate(e)),
            }
        }
        observe(Stage::AfterSync);
        self.metrics.durable_sequence = last;
        self.recovery.physical_bytes = new_physical;
        self.recovery.logical_bytes = new_logical;
        self.recovery.last_sequence = last;
        self.recovery.groups += 1;
        self.pending.clear();
        self.bytes = 0;
        self.retained_capacity = 0;
        self.since = None;
        observe(Stage::PrefixPublished);
        self.poisoned = false;
        Ok(Some(Ack { first, last }))
    }
    pub fn shutdown(&mut self) -> Result<Option<Ack>, Error> {
        let ack = self.flush()?;
        self.closed = true;
        Ok(ack)
    }
    pub fn metrics(&self) -> Metrics {
        self.metrics
    }
    pub fn recovery(&self) -> Recovery {
        self.recovery
    }
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }
    pub fn pending(&self) -> &[Vec<u8>] {
        &self.pending
    }
    pub fn backend(&self) -> &B {
        &self.backend
    }
}

#[cfg(test)]
mod sequence_tests {
    use super::*;
    use std::io::{Cursor, Read};
    struct Memory(Cursor<Vec<u8>>);
    impl Read for Memory {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.0.read(b)
        }
    }
    impl Backend for Memory {
        fn alignment(&self) -> Alignment {
            Alignment::new(512, 512).unwrap()
        }
        fn write_at(&mut self, b: &[u8], offset: u64) -> io::Result<usize> {
            let end = offset as usize + b.len();
            self.0.get_mut().resize(end, 0);
            self.0.get_mut()[offset as usize..end].copy_from_slice(b);
            Ok(b.len())
        }
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
        fn truncate(&mut self, len: u64) -> io::Result<()> {
            self.0.get_mut().truncate(len as usize);
            Ok(())
        }
    }
    #[test]
    fn final_sequence_flushes_without_intermediate_overflow() {
        let mut w =
            Writer::open(Memory(Cursor::new(vec![])), Config::default(), |_| Ok(())).unwrap();
        // Seed the state a complete dense history through MAX-1 would recover;
        // constructing that many actual frames is infeasible and unnecessary here.
        w.metrics.durable_sequence = u64::MAX - 1;
        w.recovery.last_sequence = u64::MAX - 1;
        let frame = Codec::default()
            .encode(stratum_format::RecordRef {
                sequence: u64::MAX,
                key: b"last",
                value: None,
            })
            .unwrap();
        w.admit(frame.clone(), Duration::ZERO).unwrap();
        assert_eq!(
            w.flush().unwrap(),
            Some(Ack {
                first: u64::MAX,
                last: u64::MAX
            })
        );
        assert_eq!(w.metrics().durable_sequence, u64::MAX);
        let bytes = w.backend().0.get_ref();
        assert_eq!(
            u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            u64::MAX
        );
        assert_eq!(
            u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            u64::MAX
        );
        assert!(w.admit(frame, Duration::ZERO).is_err());
        assert_eq!(w.metrics().write_calls, 1);
    }
}
