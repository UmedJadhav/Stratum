//! Buffered (OS page-cache) WAL and a synchronous durable byte-key engine.
//!
//! Success means append, `sync_all`, then publication completed. A submitted
//! failure poisons the instance; drop and recover before serving any operation.
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use stratum_format::{Codec, Decode, HEADER_BYTES, RecordRef};
use stratum_storage::{Limits, Sequence, Store, Usage, VersionedValue};

/// Injectable synchronous file boundary. Implementors must preserve normal
/// Read/Write/Seek semantics; successful sync must honor the intended barrier.
pub trait WalIo: Read + Write + Seek {
    /// Persist file data and metadata.
    fn sync_all(&mut self) -> io::Result<()>;
    /// Change length without changing the cursor.
    fn truncate(&mut self, len: u64) -> io::Result<()>;
}
impl WalIo for File {
    fn sync_all(&mut self) -> io::Result<()> {
        File::sync_all(self)
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.set_len(len)
    }
}

/// Deterministic synchronous observation points, suitable for external kill tests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Prepared,
    AppendStart,
    AppendComplete,
    SyncStart,
    SyncComplete,
    PublishStart,
    Published,
}
impl Stage {
    /// Stable names used in fault ledgers.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::AppendStart => "append-start",
            Self::AppendComplete => "append-complete",
            Self::SyncStart => "sync-start",
            Self::SyncComplete => "sync-complete",
            Self::PublishStart => "publish-start",
            Self::Published => "published",
        }
    }
}
/// Distinguishes definite admission errors, fatal recovery errors and uncertainty.
#[derive(Debug)]
pub enum Error {
    /// A configured key/value limit is outside the shared record ceilings.
    InvalidLimits,
    /// Another cooperating owner holds the file lock.
    Locked,
    /// Definite storage admission failure (no append).
    Admission(stratum_storage::Error),
    /// Definite encoding failure (no append).
    Encoding(stratum_format::Error),
    /// Invalid full record at an exact byte position; no repair is attempted.
    Corruption {
        offset: u64,
        source: stratum_format::Error,
    },
    /// Original sequence or recovered resource state is incompatible.
    Replay {
        offset: u64,
        source: stratum_storage::ReplayError,
    },
    /// Startup I/O failed; the database is not ready.
    Io {
        operation: &'static str,
        source: io::Error,
    },
    /// Bytes might have reached storage. This writer is now poisoned.
    Indeterminate { stage: Stage, source: io::Error },
    /// An earlier submission failed (or an observation hook unwound).
    Poisoned,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WAL: {self:?}")
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Admission(e) => Some(e),
            Self::Replay { source: e, .. } => Some(e),
            Self::Encoding(e) | Self::Corruption { source: e, .. } => Some(e),
            Self::Io { source, .. } | Self::Indeterminate { source, .. } => Some(source),
            _ => None,
        }
    }
}
fn io_error(operation: &'static str, source: io::Error) -> Error {
    Error::Io { operation, source }
}

/// Bounded streaming recovery accounting.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Recovery {
    pub records: u64,
    pub valid_bytes: u64,
    pub truncated_bytes: u64,
    /// Maximum frame buffer length used; independent of total log length.
    pub max_frame_bytes: usize,
}
/// The engine owns one WAL cursor, one sequence authority and its directory handle.
/// There is no destructor flush: acknowledged writes already passed their barrier.
pub struct Engine<I: WalIo = File> {
    io: I,
    store: Store,
    codec: Codec,
    poisoned: bool,
    recovery: Recovery,
    _directory: Option<File>,
}
impl Engine<File> {
    /// Open existing history or create an empty database in a single new directory.
    /// The parent must exist. Exclusive advisory lock covers recovery and writes.
    ///
    /// # Errors
    /// Rejects competing writers, unsupported limits, corruption, incompatible
    /// replay state and all file/directory/lock/sync failures.
    pub fn open_or_recover(path: impl AsRef<Path>, limits: Limits) -> Result<Self, Error> {
        validate_limits(limits)?;
        let path = path.as_ref();
        match fs::create_dir(path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(io_error("create database directory", e)),
        }
        let directory = File::open(path).map_err(|e| io_error("open database directory", e))?;
        if !directory
            .metadata()
            .map_err(|e| io_error("stat directory", e))?
            .is_dir()
        {
            return Err(io_error(
                "open database directory",
                io::Error::other("not a directory"),
            ));
        }
        // Also sync on retry: a prior creation may have died before its parent sync.
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(parent)
            .and_then(|f| f.sync_all())
            .map_err(|e| io_error("sync parent directory", e))?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.join("data.wal"))
            .map_err(|e| io_error("open WAL", e))?;
        file.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Error::Locked,
            TryLockError::Error(e) => io_error("lock WAL", e),
        })?;
        let mut engine = Self::recover_exclusive(file, limits)?;
        directory
            .sync_all()
            .map_err(|e| io_error("sync database directory", e))?;
        engine._directory = Some(directory);
        Ok(engine)
    }
}
impl<I: WalIo> Engine<I> {
    /// Recover an exclusively owned I/O object, useful for deterministic adapters.
    /// Caller must enforce exclusive access and persist its containing name before
    /// using this engine. Prefer `open_or_recover` for filesystem databases.
    ///
    /// # Errors
    /// Fails on I/O, complete invalid records, non-increasing sequences or limits.
    /// Truncation occurs only after the entire replay has succeeded.
    pub fn recover_exclusive(mut io: I, limits: Limits) -> Result<Self, Error> {
        validate_limits(limits)?;
        let codec = Codec::default();
        let mut store = Store::new(limits);
        io.seek(SeekFrom::Start(0))
            .map_err(|e| io_error("seek recovery", e))?;
        let recovery = recover(&mut io, &mut store, codec)?;
        if recovery.truncated_bytes != 0 {
            io.truncate(recovery.valid_bytes)
                .map_err(|e| io_error("truncate torn tail", e))?;
        }
        // Sync recovered unacknowledged full records and any truncation before append.
        io.sync_all()
            .map_err(|e| io_error("sync recovered prefix", e))?;
        io.seek(SeekFrom::Start(recovery.valid_bytes))
            .map_err(|e| io_error("seek append", e))?;
        Ok(Self {
            io,
            store,
            codec,
            poisoned: false,
            recovery,
            _directory: None,
        })
    }
    /// Raise the sequence floor only after this generation has been replayed.
    /// Used by a catalog owner that independently validated all live sources.
    pub fn advance_sequence_floor(&mut self, floor: u64) -> Result<(), Error> {
        self.ready()?;
        self.store.advance_sequence_floor(floor);
        Ok(())
    }

    /// Read a version including its tombstone without scanning the memtable.
    pub fn version(&self, key: &[u8]) -> Result<Option<&VersionedValue>, Error> {
        self.ready()?;
        self.store.version(key).map_err(Error::Admission)
    }

    /// Recovery observations from the last open.
    pub const fn recovery(&self) -> Recovery {
        self.recovery
    }
    /// Last published sequence (diagnostics remain available when poisoned).
    pub fn last_sequence(&self) -> Sequence {
        self.store.last_sequence()
    }
    /// Logical state accounting, excluding allocator overhead and WAL bytes.
    pub fn usage(&self) -> Usage {
        self.store.usage()
    }
    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }
    fn ready(&self) -> Result<(), Error> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(())
        }
    }
    /// Return the owned current value. A poisoned engine cannot serve reads.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        self.ready()?;
        self.store.get(key).map_err(Error::Admission)
    }
    /// Ordered visible pairs; mutation cannot occur while references are retained.
    pub fn live_iter(&self) -> Result<impl Iterator<Item = (&[u8], &[u8])>, Error> {
        self.ready()?;
        Ok(self.store.live_iter())
    }
    /// Ordered versions including tombstones, for downstream storage layers.
    pub fn iter(&self) -> Result<impl Iterator<Item = (&[u8], &VersionedValue)>, Error> {
        self.ready()?;
        Ok(self.store.iter())
    }
    /// Append, sync and publish PUT. Empty value is present, not deletion.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<Sequence, Error> {
        self.mutate_observed(key, Some(value), |_| {})
    }
    /// Append, sync and publish DELETE, retaining its sequence and tombstone.
    pub fn delete(&mut self, key: &[u8]) -> Result<Sequence, Error> {
        self.mutate_observed(key, None, |_| {})
    }
    /// Instrumented mutation. Hooks run at exact stages; a panic after preparation
    /// poisons the engine. There is no success response until this returns Ok.
    ///
    /// # Errors
    /// Admission/encoding errors submit nothing. Append/sync failures are
    /// indeterminate and poison all further reads and writes until recovery.
    pub fn mutate_observed(
        &mut self,
        key: &[u8],
        value: Option<&[u8]>,
        mut observe: impl FnMut(Stage),
    ) -> Result<Sequence, Error> {
        self.ready()?;
        let prepared = self.store.prepare(key, value).map_err(Error::Admission)?;
        let encoded = self
            .codec
            .encode(RecordRef {
                sequence: prepared.sequence().as_u64(),
                key: prepared.key(),
                value: prepared.value(),
            })
            .map_err(Error::Encoding)?;
        // Set first, so unwinding a hook cannot allow continued use after submission.
        self.poisoned = true;
        observe(Stage::Prepared);
        observe(Stage::AppendStart);
        self.io
            .write_all(&encoded)
            .map_err(|source| Error::Indeterminate {
                stage: Stage::AppendStart,
                source,
            })?;
        observe(Stage::AppendComplete);
        observe(Stage::SyncStart);
        self.io.sync_all().map_err(|source| Error::Indeterminate {
            stage: Stage::SyncStart,
            source,
        })?;
        observe(Stage::SyncComplete);
        observe(Stage::PublishStart);
        let sequence = prepared.commit();
        observe(Stage::Published);
        self.poisoned = false;
        Ok(sequence)
    }
}
fn validate_limits(limits: Limits) -> Result<(), Error> {
    if limits.max_key_bytes > stratum_format::MAX_KEY_BYTES
        || limits.max_value_bytes > stratum_format::MAX_VALUE_BYTES
    {
        Err(Error::InvalidLimits)
    } else {
        Ok(())
    }
}
fn fill(io: &mut impl Read, out: &mut [u8]) -> io::Result<usize> {
    let mut done = 0;
    while done < out.len() {
        match io.read(&mut out[done..]) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}
fn recover(io: &mut impl Read, store: &mut Store, codec: Codec) -> Result<Recovery, Error> {
    let mut report = Recovery {
        max_frame_bytes: HEADER_BYTES,
        ..Recovery::default()
    };
    // Fixed capacity avoids geometric growth above the validated frame ceiling.
    let mut frame = Vec::with_capacity(codec.limits().max_record_bytes);
    frame.resize(HEADER_BYTES, 0);
    loop {
        frame.resize(HEADER_BYTES, 0);
        let got = fill(io, &mut frame).map_err(|e| io_error("read header", e))?;
        if got < HEADER_BYTES {
            report.truncated_bytes = got as u64;
            break;
        }
        let needed = match codec.decode(&frame) {
            Decode::Incomplete { needed } => needed,
            Decode::Invalid(source) => {
                return Err(Error::Corruption {
                    offset: report.valid_bytes,
                    source,
                });
            }
            Decode::Complete { .. } => unreachable!("header alone cannot hold a complete record"),
        };
        // Codec validated and checked every length before this allocation.
        frame.resize(needed, 0);
        report.max_frame_bytes = report.max_frame_bytes.max(needed);
        let body = fill(io, &mut frame[HEADER_BYTES..]).map_err(|e| io_error("read body", e))?;
        if body < needed - HEADER_BYTES {
            report.truncated_bytes = (HEADER_BYTES + body) as u64;
            break;
        }
        match codec.decode(&frame) {
            Decode::Complete { record, consumed } => {
                store
                    .replay(record.sequence, record.key, record.value)
                    .map_err(|source| Error::Replay {
                        offset: report.valid_bytes,
                        source,
                    })?;
                report.valid_bytes =
                    report
                        .valid_bytes
                        .checked_add(consumed as u64)
                        .ok_or_else(|| {
                            io_error("recovery offset", io::Error::other("offset overflow"))
                        })?;
                report.records += 1;
            }
            Decode::Invalid(source) => {
                return Err(Error::Corruption {
                    offset: report.valid_bytes,
                    source,
                });
            }
            Decode::Incomplete { .. } => unreachable!("validated length was completely read"),
        }
    }
    Ok(report)
}
