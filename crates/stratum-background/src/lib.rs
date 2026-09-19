//! Bounded background maintenance for the authoritative LSM engine.
//! A foreground owner assigns sequences and installs durable worker outputs.
//! One frozen generation plus one active generation bounds memory; overload is
//! rejected before mutation. The queue is the workspace bounded MPMC transport.
#![forbid(unsafe_code)]
mod pool;
use pool::Pool;
use std::{path::Path, thread, time::Duration};
pub use stratum_engine::Options as EngineOptions;
pub use stratum_engine::background::{
    Event, Fault, Identity, Kind, Observer, SequenceRange, Stats, Usage,
};
use stratum_engine::background::{Finished, Owner, Work};

/// Concurrency and admission are independent. Limits include completed results.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub engine: EngineOptions,
    pub workers: usize,
    pub outstanding: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            engine: EngineOptions::default(),
            workers: 2,
            outstanding: 2,
        }
    }
}
/// Foreground errors distinguish definite admission rejection from WAL outcomes.
#[derive(Debug)]
pub enum Error {
    /// Nothing was appended for this operation; retry after polling maintenance.
    Backpressure,
    /// A previous maintenance failure awaits explicit inspection. This request
    /// was not appended. Use take_failures; old durable ACKs remain valid.
    MaintenancePending,
    /// No new mutation accepted after explicit stop.
    Stopped,
    /// Rotation/admission/cleanup failed before the requested mutation was
    /// submitted. Nested catalog uncertainty concerns maintenance, not this write.
    Maintenance(stratum_engine::Error),
    /// Foreground engine failure; inspect nested WAL indeterminate semantics.
    Engine(stratum_engine::Error),
    /// Worker creation failed before any foreground mutation.
    Worker(std::io::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "background: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<stratum_engine::Error> for Error {
    fn from(e: stratum_engine::Error) -> Self {
        Self::Engine(e)
    }
}
/// One failed owned job. No unbounded error history is retained internally.
#[derive(Debug)]
pub struct Failure {
    pub identity: Identity,
    pub error: stratum_engine::Error,
}
/// Shutdown joins every worker and reports unresolved maintenance. Remaining
/// active/frozen WALs are replayable; every successful mutation was already synced.
#[derive(Debug)]
pub struct Shutdown {
    pub stats: Stats,
    pub usage: Usage,
    pub failures: Vec<Failure>,
    pub peak_outstanding: usize,
    pub peak_immutable_bytes: usize,
}
/// Single foreground owner, movable between threads but externally serialized.
/// GET returns owned values. Drop joins workers while retaining every WAL; use
/// shutdown to install completions and inspect errors before releasing ownership.
pub struct Background {
    // Join/drop the pool before releasing database ownership and immutable views.
    pool: Pool<Work, Finished>,
    owner: Owner,
    pending: Vec<Identity>,
    failures: Vec<Failure>,
    stopped: bool,
    next_fault: Option<Fault>,
    observer: Option<Observer>,
    peak_immutable_bytes: usize,
}
impl Background {
    /// Recover using the safe buffered reader and start one or two workers.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self, Error> {
        let pool = Pool::new(options.workers, options.outstanding, Work::execute)
            .map_err(Error::Worker)?;
        let owner = Owner::open(path, options.engine)?;
        let peak_immutable_bytes = owner.usage().immutable_payload_bytes;
        Ok(Self {
            pool,
            owner,
            pending: Vec::with_capacity(2),
            failures: Vec::with_capacity(2),
            stopped: false,
            next_fault: None,
            observer: None,
            peak_immutable_bytes,
        })
    }
    fn admission(&self) -> Result<(), Error> {
        if self.stopped {
            return Err(Error::Stopped);
        }
        if !self.failures.is_empty() {
            return Err(Error::MaintenancePending);
        }
        if !self.pool.available() {
            return Err(Error::Backpressure);
        }
        Ok(())
    }
    fn submit(&mut self, work: Work) -> Result<(), Error> {
        let identity = work.identity();
        match self.pool.submit(identity.file_id, work) {
            Ok(()) => {
                self.pending.push(identity);
                self.peak_immutable_bytes = self
                    .peak_immutable_bytes
                    .max(self.owner.usage().immutable_payload_bytes);
                Ok(())
            }
            Err(original) => {
                // Defensive terminal cancellation: owner retains frozen WAL and
                // live inputs. Never treat rejected ownership as successful work.
                self.owner.cancel(original)?;
                self.failures.push(Failure {
                    identity,
                    error: stratum_engine::Error::Corrupt("worker submission rejected"),
                });
                Err(Error::MaintenancePending)
            }
        }
    }
    /// Schedule one flush. Queue admission precedes any catalog rotation.
    pub fn flush(&mut self) -> Result<bool, Error> {
        self.poll();
        self.admission()?;
        if self.owner.flush_pending() {
            return Err(Error::Backpressure);
        }
        let work = self
            .owner
            .prepare_flush(self.next_fault.take(), self.observer.clone())
            .map_err(Error::Maintenance)?;
        match work {
            Some(work) => {
                self.submit(work)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }
    /// Capture an explicit live input set. No catalog ownership crosses worker I/O.
    pub fn compact(&mut self, selected: &[u64]) -> Result<bool, Error> {
        self.poll();
        self.admission()?;
        if self.owner.compaction_pending() {
            return Err(Error::Backpressure);
        }
        let work = self
            .owner
            .prepare_compaction(selected, self.next_fault.take(), self.observer.clone())
            .map_err(Error::Maintenance)?;
        match work {
            Some(work) => {
                self.submit(work)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }
    /// Honor the L0 compaction trigger before a foreground mutation. Defer when another
    /// maintenance reservation is using capacity; explicit compact can still
    /// overlap with flush when its independent budgets permit.
    pub fn compact_if_needed(&mut self) -> Result<bool, Error> {
        self.poll();
        if !self.owner.compaction_due()
            || self.owner.compaction_pending()
            || self.owner.flush_pending()
            || !self.pool.available()
        {
            return Ok(false);
        }
        let selected = self
            .owner
            .table_info()
            .iter()
            .map(|t| t.id)
            .collect::<Vec<_>>();
        self.compact(&selected)
    }
    /// Append and sync once; maintenance never runs after this operation's ACK.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<u64, Error> {
        self.mutate(key, Some(value))
    }
    pub fn delete(&mut self, key: &[u8]) -> Result<u64, Error> {
        self.mutate(key, None)
    }
    fn mutate(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<u64, Error> {
        self.poll();
        if self.stopped {
            return Err(Error::Stopped);
        }
        if !self.failures.is_empty() {
            return Err(Error::MaintenancePending);
        }
        if self.owner.needs_flush() {
            self.flush()?;
            if self.owner.needs_flush() {
                return Err(Error::Backpressure);
            }
        }
        self.compact_if_needed()?;
        Ok(self.owner.mutate(key, value)?)
    }
    /// Read through immutable memory even if a worker failed or is still running.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.owner.get(key)?)
    }
    /// Install all currently available completions. Failures remain visible and
    /// block future admission until explicitly taken; GET remains available unless
    /// catalog/foreground WAL authority itself became indeterminate.
    pub fn poll(&mut self) -> usize {
        let mut completed = 0;
        while let Some(completion) = self.pool.pop() {
            let Some(position) = self.pending.iter().position(|p| p.file_id == completion.id)
            else {
                unreachable!("pool returns only submitted owned jobs")
            };
            let identity = self.pending.swap_remove(position);
            let result = match completion.result {
                Ok(finished) => self.owner.install(finished),
                // Work::execute catches diagnostic/I/O panics while retaining Work.
                // A transport-level panic conservatively retains Owner's charge
                // and WAL until recovery; no copied identity releases ownership.
                Err(()) => Err(stratum_engine::Error::Corrupt(
                    "worker transport panic; reopen required",
                )),
            };
            if let Err(error) = result {
                self.failures.push(Failure { identity, error });
            }
            completed += 1;
        }
        completed
    }
    /// Wait for already admitted maintenance, without scheduling additional work.
    pub fn drain(&mut self) {
        while self.pool.outstanding() != 0 {
            self.poll();
            if self.pool.outstanding() != 0 {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
    /// Inspect/acknowledge maintenance errors; retries use fresh output IDs and
    /// retain the same frozen WAL's original sequence range.
    pub fn take_failures(&mut self) -> Vec<Failure> {
        std::mem::take(&mut self.failures)
    }
    pub fn outstanding(&self) -> usize {
        self.pool.outstanding()
    }
    pub fn usage(&self) -> Usage {
        self.owner.usage()
    }
    pub fn stats(&self) -> Stats {
        self.owner.stats()
    }
    pub fn last_sequence(&self) -> u64 {
        self.owner.last_sequence()
    }
    pub fn table_info(&self) -> Vec<stratum_engine::TableInfo> {
        self.owner.table_info()
    }
    /// Clean up only when no worker can still refer to obsolete output paths.
    pub fn cleanup(&mut self) -> Result<(), Error> {
        self.admission()?;
        self.owner.cleanup().map_err(Error::Maintenance)
    }
    pub fn inject_fault(&mut self, fault: Fault) {
        self.next_fault = Some(fault);
    }
    pub fn inject_catalog_fault(&mut self, fault: stratum_engine::Fault) {
        self.owner.inject_catalog_fault(fault);
    }
    pub fn observe(&mut self, observer: Observer) {
        self.observer = Some(observer);
    }
    /// Stop admission, resolve queued work, join workers, and report retained WALs.
    pub fn shutdown(mut self) -> Shutdown {
        self.stopped = true;
        self.drain();
        let report = Shutdown {
            stats: self.owner.stats(),
            usage: self.owner.usage(),
            failures: self.take_failures(),
            peak_outstanding: self.pool.peak,
            peak_immutable_bytes: self.peak_immutable_bytes,
        };
        drop(self); // joins before releasing OWNER
        report
    }
}
