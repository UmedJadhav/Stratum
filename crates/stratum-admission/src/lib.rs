//! Deterministic, owner-serialized admission and maintenance policy.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    pub count: u64,
    pub bytes: u64,
}
impl Usage {
    fn add(self, bytes: u64, limit: Self) -> Result<Self, Error> {
        let next = Self {
            count: self.count.checked_add(1).ok_or(Error::Overflow)?,
            bytes: self.bytes.checked_add(bytes).ok_or(Error::Overflow)?,
        };
        if next.count > limit.count || next.bytes > limit.bytes {
            return Err(Error::Capacity);
        }
        Ok(next)
    }
    fn sub(self, bytes: u64) -> Result<Self, Error> {
        Ok(Self {
            count: self.count.checked_sub(1).ok_or(Error::Accounting)?,
            bytes: self.bytes.checked_sub(bytes).ok_or(Error::Accounting)?,
        })
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidConfig,
    Capacity,
    Overflow,
    Accounting,
    UnknownConnection,
    UnknownShard,
    Closing,
    Deadline,
    Stopped,
    Slowdown,
    IncompleteStats,
    StaleStats,
    DiskFull,
    ForeignTicket,
    StaleTicket,
    InvalidState,
    ClockRegression,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "admission: {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Copy, Debug)]
pub struct Watermark {
    pub recovery: u64,
    pub soft: u64,
    pub hard: u64,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct Pressure {
    pub active_bytes: u64,
    pub immutable_bytes: u64,
    pub pending_flushes: u64,
    pub l0_overlap: u64,
    pub debt_bytes: u64,
}
impl Pressure {
    fn values(self) -> [u64; 5] {
        [
            self.active_bytes,
            self.immutable_bytes,
            self.pending_flushes,
            self.l0_overlap,
            self.debt_bytes,
        ]
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    Open,
    Slow,
    Stopped,
}
#[derive(Clone, Copy, Debug)]
pub struct DiskStats {
    /// Budget available to this database, not filesystem free space.
    pub capacity: u64,
    pub live: u64,
    pub pinned_obsolete: u64,
    pub retained_wal: u64,
    /// Expected outputs not already represented by controller maintenance tickets.
    pub expected_outputs: u64,
    pub reserve: u64,
    pub complete: bool,
}
impl DiskStats {
    pub fn headroom(self, outstanding: u64) -> Result<u64, Error> {
        if !self.complete {
            return Err(Error::IncompleteStats);
        }
        let required = [
            self.live,
            self.pinned_obsolete,
            self.retained_wal,
            self.expected_outputs,
            self.reserve,
            outstanding,
        ]
        .into_iter()
        .try_fold(0_u64, |sum, n| sum.checked_add(n).ok_or(Error::Overflow))?;
        self.capacity.checked_sub(required).ok_or(Error::DiskFull)
    }
}
#[derive(Clone, Debug)]
pub struct Config {
    pub ingress: Usage,
    pub connection: Usage,
    pub shard: Usage,
    pub storage: Usage,
    pub maintenance: Usage,
    pub max_connections: usize,
    pub shards: usize,
    /// active, immutable, pending flushes, L0 overlap, compaction debt.
    pub watermarks: [Watermark; 5],
    pub slowdown_ticks: u64,
    pub max_stats_age: u64,
}
#[derive(Debug)]
struct Connection {
    usage: Usage,
    closing: bool,
}
#[derive(Debug)]
struct Shard {
    usage: Usage,
    observation: Option<(u64, Pressure)>,
    mode: Mode,
    next_slow: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    Queued,
    Admitted,
    Uncertain,
}
#[derive(Clone, Copy, Debug)]
struct Entry {
    connection: u64,
    shard: usize,
    bytes: u64,
    disk_bytes: u64,
    deadline: u64,
    state: State,
}
/// Not clonable; dropping this does not release potentially durable work.
#[derive(Debug)]
#[must_use]
pub struct Ticket {
    owner: Arc<()>,
    id: u64,
}
#[derive(Debug)]
#[must_use]
pub struct MaintenanceTicket {
    owner: Arc<()>,
    id: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cancellation {
    RejectedBeforeMutation,
    Uncertain,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Terminal {
    Durable,
    FailedBeforeMutation,
    Uncertain,
}
#[derive(Clone, Copy, Debug)]
pub struct Request {
    pub connection: u64,
    pub shard: usize,
    pub bytes: u64,
    pub disk_bytes: u64,
    pub deadline: u64,
}
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Snapshot {
    pub ingress: Usage,
    pub storage: Usage,
    pub maintenance: Usage,
    pub disk_reserved: u64,
    pub queued: usize,
    pub admitted: usize,
    pub uncertain: usize,
}
#[derive(Debug)]
pub struct Controller {
    config: Config,
    owner: Arc<()>,
    next_id: u64,
    now: u64,
    ingress: Usage,
    storage: Usage,
    maintenance: Usage,
    disk_reserved: u64,
    disk: Option<(u64, DiskStats)>,
    connections: BTreeMap<u64, Connection>,
    shards: Vec<Shard>,
    writes: BTreeMap<u64, Entry>,
    jobs: BTreeMap<u64, (u64, u64)>,
}
impl Controller {
    pub fn new(config: Config) -> Result<Self, Error> {
        if config.shards == 0
            || config.max_connections == 0
            || config.slowdown_ticks == 0
            || config
                .watermarks
                .iter()
                .any(|w| !(w.recovery < w.soft && w.soft < w.hard))
            || [
                config.ingress,
                config.connection,
                config.shard,
                config.storage,
                config.maintenance,
            ]
            .iter()
            .any(|u| u.count == 0 || u.bytes == 0)
        {
            return Err(Error::InvalidConfig);
        }
        let shards = (0..config.shards)
            .map(|_| Shard {
                usage: Usage::default(),
                observation: None,
                mode: Mode::Open,
                next_slow: 0,
            })
            .collect();
        Ok(Self {
            config,
            owner: Arc::new(()),
            next_id: 0,
            now: 0,
            ingress: Usage::default(),
            storage: Usage::default(),
            maintenance: Usage::default(),
            disk_reserved: 0,
            disk: None,
            connections: BTreeMap::new(),
            shards,
            writes: BTreeMap::new(),
            jobs: BTreeMap::new(),
        })
    }
    fn clock(&mut self, now: u64) -> Result<(), Error> {
        if now < self.now {
            return Err(Error::ClockRegression);
        }
        self.now = now;
        Ok(())
    }
    fn fresh(&self, at: u64, now: u64) -> Result<(), Error> {
        if now.checked_sub(at).ok_or(Error::ClockRegression)? > self.config.max_stats_age {
            Err(Error::StaleStats)
        } else {
            Ok(())
        }
    }
    pub fn open_connection(&mut self, id: u64) -> Result<(), Error> {
        if self.connections.contains_key(&id) {
            return Err(Error::InvalidState);
        }
        if self.connections.len() >= self.config.max_connections {
            return Err(Error::Capacity);
        }
        self.connections.insert(
            id,
            Connection {
                usage: Usage::default(),
                closing: false,
            },
        );
        Ok(())
    }
    pub fn observe_shard(
        &mut self,
        shard: usize,
        now: u64,
        pressure: Pressure,
    ) -> Result<Mode, Error> {
        self.clock(now)?;
        let s = self.shards.get_mut(shard).ok_or(Error::UnknownShard)?;
        s.observation = Some((now, pressure));
        s.mode = mode(s.mode, pressure.values(), self.config.watermarks);
        Ok(s.mode)
    }
    pub fn observe_disk(&mut self, now: u64, disk: DiskStats) -> Result<(), Error> {
        self.clock(now)?;
        self.disk = Some((now, disk));
        Ok(())
    }
    pub fn shard_mode(&self, shard: usize) -> Result<Mode, Error> {
        Ok(self.shards.get(shard).ok_or(Error::UnknownShard)?.mode)
    }
    pub fn connection_usage(&self, id: u64) -> Option<Usage> {
        self.connections.get(&id).map(|c| c.usage)
    }
    pub fn shard_usage(&self, id: usize) -> Option<Usage> {
        self.shards.get(id).map(|s| s.usage)
    }
    fn disk_charge(&self, now: u64, bytes: u64) -> Result<u64, Error> {
        let (at, disk) = self.disk.ok_or(Error::IncompleteStats)?;
        self.fresh(at, now)?;
        let next = self
            .disk_reserved
            .checked_add(bytes)
            .ok_or(Error::Overflow)?;
        disk.headroom(next)?;
        Ok(next)
    }
    pub fn reserve(&mut self, now: u64, r: Request) -> Result<Ticket, Error> {
        self.clock(now)?;
        if now >= r.deadline {
            return Err(Error::Deadline);
        }
        if r.bytes == 0 {
            return Err(Error::InvalidConfig);
        }
        let c = self
            .connections
            .get(&r.connection)
            .ok_or(Error::UnknownConnection)?;
        if c.closing {
            return Err(Error::Closing);
        }
        let s = self.shards.get(r.shard).ok_or(Error::UnknownShard)?;
        let (at, mut pressure) = s.observation.ok_or(Error::IncompleteStats)?;
        self.fresh(at, now)?;
        pressure.active_bytes = pressure
            .active_bytes
            .checked_add(s.usage.bytes)
            .and_then(|n| n.checked_add(r.bytes))
            .ok_or(Error::Overflow)?;
        let next_mode = mode(s.mode, pressure.values(), self.config.watermarks);
        // A projected hard crossing latches stop even though the request is rejected.
        self.shards[r.shard].mode = next_mode;
        if next_mode == Mode::Stopped {
            return Err(Error::Stopped);
        }
        let s = &self.shards[r.shard];
        if next_mode == Mode::Slow && now < s.next_slow {
            return Err(Error::Slowdown);
        }
        let next_slow = if next_mode == Mode::Slow {
            now.checked_add(self.config.slowdown_ticks)
                .ok_or(Error::Overflow)?
        } else {
            s.next_slow
        };
        let ingress = self.ingress.add(r.bytes, self.config.ingress)?;
        let connection = c.usage.add(r.bytes, self.config.connection)?;
        let shard = s.usage.add(r.bytes, self.config.shard)?;
        let storage = self.storage.add(r.bytes, self.config.storage)?;
        let disk = self.disk_charge(now, r.disk_bytes)?;
        let id = self.next_id.checked_add(1).ok_or(Error::Overflow)?;
        self.writes.insert(
            id,
            Entry {
                connection: r.connection,
                shard: r.shard,
                bytes: r.bytes,
                disk_bytes: r.disk_bytes,
                deadline: r.deadline,
                state: State::Queued,
            },
        );
        self.next_id = id;
        self.ingress = ingress;
        self.storage = storage;
        self.disk_reserved = disk;
        self.connections
            .get_mut(&r.connection)
            .ok_or(Error::Accounting)?
            .usage = connection;
        self.shards[r.shard].usage = shard;
        self.shards[r.shard].next_slow = next_slow;
        Ok(Ticket {
            owner: Arc::clone(&self.owner),
            id,
        })
    }
    fn entry(&self, ticket: &Ticket) -> Result<Entry, Error> {
        if !Arc::ptr_eq(&self.owner, &ticket.owner) {
            return Err(Error::ForeignTicket);
        }
        self.writes
            .get(&ticket.id)
            .copied()
            .ok_or(Error::StaleTicket)
    }
    pub fn state(&self, ticket: &Ticket) -> Result<State, Error> {
        Ok(self.entry(ticket)?.state)
    }
    /// Check the deadline before mutation or handing ownership to an external queue.
    /// After this point the work must reach a terminal result even if its client leaves.
    pub fn begin(&mut self, now: u64, ticket: &Ticket) -> Result<(), Error> {
        self.clock(now)?;
        let e = self.entry(ticket)?;
        if e.state != State::Queued {
            return Err(Error::InvalidState);
        }
        if now >= e.deadline {
            self.release(ticket.id, e)?;
            return Err(Error::Deadline);
        }
        self.writes
            .get_mut(&ticket.id)
            .ok_or(Error::StaleTicket)?
            .state = State::Admitted;
        Ok(())
    }
    /// Queued means the caller still exclusively owns all buffers and can reclaim
    /// them synchronously. Call `begin` before handing ownership to another queue.
    pub fn cancel(&mut self, ticket: &Ticket) -> Result<Cancellation, Error> {
        let e = self.entry(ticket)?;
        if e.state == State::Queued {
            self.release(ticket.id, e)?;
            Ok(Cancellation::RejectedBeforeMutation)
        } else {
            self.writes
                .get_mut(&ticket.id)
                .ok_or(Error::StaleTicket)?
                .state = State::Uncertain;
            Ok(Cancellation::Uncertain)
        }
    }
    /// Call only after terminal storage completion AND reclamation of all charged
    /// buffers/queue entries, including response buffers after disconnect.
    pub fn finish(&mut self, ticket: &Ticket, terminal: Terminal) -> Result<(), Error> {
        let e = self.entry(ticket)?;
        if e.state == State::Queued && terminal != Terminal::FailedBeforeMutation {
            return Err(Error::InvalidState);
        }
        self.release(ticket.id, e)
    }
    fn release(&mut self, id: u64, e: Entry) -> Result<(), Error> {
        let ingress = self.ingress.sub(e.bytes)?;
        let storage = self.storage.sub(e.bytes)?;
        let c = self
            .connections
            .get(&e.connection)
            .ok_or(Error::Accounting)?;
        let connection = c.usage.sub(e.bytes)?;
        let shard = self.shards[e.shard].usage.sub(e.bytes)?;
        let disk = self
            .disk_reserved
            .checked_sub(e.disk_bytes)
            .ok_or(Error::Accounting)?;
        let remove_connection = c.closing && connection.count == 0;
        self.writes.remove(&id);
        self.ingress = ingress;
        self.storage = storage;
        self.disk_reserved = disk;
        self.shards[e.shard].usage = shard;
        if remove_connection {
            self.connections.remove(&e.connection);
        } else {
            self.connections
                .get_mut(&e.connection)
                .ok_or(Error::Accounting)?
                .usage = connection;
        }
        Ok(())
    }
    /// Queued work is rejected; admitted work retains every reservation until finish.
    pub fn close_connection(&mut self, id: u64) -> Result<(usize, usize), Error> {
        self.connections
            .get_mut(&id)
            .ok_or(Error::UnknownConnection)?
            .closing = true;
        let ids: Vec<_> = self
            .writes
            .iter()
            .filter(|(_, e)| e.connection == id)
            .map(|(&id, &e)| (id, e))
            .collect();
        let mut rejected = 0;
        let mut uncertain = 0;
        for (key, e) in ids {
            if e.state == State::Queued {
                self.release(key, e)?;
                rejected += 1;
            } else {
                self.writes.get_mut(&key).ok_or(Error::Accounting)?.state = State::Uncertain;
                uncertain += 1;
            }
        }
        if self
            .connections
            .get(&id)
            .is_some_and(|c| c.usage.count == 0)
        {
            self.connections.remove(&id);
        }
        Ok((rejected, uncertain))
    }
    pub fn reserve_maintenance(
        &mut self,
        now: u64,
        bytes: u64,
        output_bytes: u64,
    ) -> Result<MaintenanceTicket, Error> {
        self.clock(now)?;
        if bytes == 0 {
            return Err(Error::InvalidConfig);
        }
        let usage = self.maintenance.add(bytes, self.config.maintenance)?;
        let disk = self.disk_charge(now, output_bytes)?;
        let id = self.next_id.checked_add(1).ok_or(Error::Overflow)?;
        self.jobs.insert(id, (bytes, output_bytes));
        self.next_id = id;
        self.maintenance = usage;
        self.disk_reserved = disk;
        Ok(MaintenanceTicket {
            owner: Arc::clone(&self.owner),
            id,
        })
    }
    pub fn finish_maintenance(&mut self, ticket: &MaintenanceTicket) -> Result<(), Error> {
        if !Arc::ptr_eq(&self.owner, &ticket.owner) {
            return Err(Error::ForeignTicket);
        }
        let &(bytes, output) = self.jobs.get(&ticket.id).ok_or(Error::StaleTicket)?;
        let usage = self.maintenance.sub(bytes)?;
        let disk = self
            .disk_reserved
            .checked_sub(output)
            .ok_or(Error::Accounting)?;
        self.jobs.remove(&ticket.id);
        self.maintenance = usage;
        self.disk_reserved = disk;
        Ok(())
    }
    pub fn snapshot(&self) -> Snapshot {
        let mut result = Snapshot {
            ingress: self.ingress,
            storage: self.storage,
            maintenance: self.maintenance,
            disk_reserved: self.disk_reserved,
            ..Snapshot::default()
        };
        for e in self.writes.values() {
            match e.state {
                State::Queued => result.queued += 1,
                State::Admitted => result.admitted += 1,
                State::Uncertain => result.uncertain += 1,
            }
        }
        result
    }
}
fn mode(previous: Mode, values: [u64; 5], marks: [Watermark; 5]) -> Mode {
    if values.iter().zip(marks).any(|(&v, w)| v >= w.hard) {
        Mode::Stopped
    } else if values.iter().zip(marks).all(|(&v, w)| v <= w.recovery) {
        Mode::Open
    } else if previous == Mode::Stopped {
        Mode::Stopped
    } else if previous == Mode::Slow || values.iter().zip(marks).any(|(&v, w)| v >= w.soft) {
        Mode::Slow
    } else {
        Mode::Open
    }
}

/// Fixed service cycle: N foreground dispatches, one flush, one compaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Service {
    Foreground,
    Flush,
    Compaction,
}
#[derive(Debug)]
pub struct ServiceQuota {
    foreground: u32,
    cursor: u32,
}
impl ServiceQuota {
    pub fn new(foreground: u32) -> Result<Self, Error> {
        if foreground == 0 || foreground > u32::MAX - 2 {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            foreground,
            cursor: 0,
        })
    }
    /// Readiness must mean dispatchable under count/byte reservations.
    pub fn next(&mut self, ready: [bool; 3]) -> Option<Service> {
        if !ready.iter().any(|r| *r) {
            return None;
        }
        // Skip an unavailable foreground run in O(1), even for a huge quota.
        for _ in 0..3 {
            if self.cursor < self.foreground {
                if ready[0] {
                    self.cursor += 1;
                    return Some(Service::Foreground);
                }
                self.cursor = self.foreground;
            }
            if self.cursor == self.foreground {
                self.cursor += 1;
                if ready[1] {
                    return Some(Service::Flush);
                }
            }
            if self.cursor == self.foreground + 1 {
                self.cursor = 0;
                if ready[2] {
                    return Some(Service::Compaction);
                }
            }
        }
        None
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Source {
    Connection,
    Routed,
    Completion,
    Timer,
}
#[derive(Debug, Default)]
pub struct SourceRotation {
    cursor: usize,
}
impl SourceRotation {
    pub fn next(&mut self, ready: [bool; 4]) -> Option<Source> {
        for _ in 0..4 {
            let n = self.cursor;
            self.cursor = (n + 1) % 4;
            if ready[n] {
                return Some(
                    [
                        Source::Connection,
                        Source::Routed,
                        Source::Completion,
                        Source::Timer,
                    ][n],
                );
            }
        }
        None
    }
}
/// The caller supplies observed monotonic time; no sleep or preemption is implied.
#[derive(Debug)]
pub struct TurnBudget {
    start: u64,
    last: u64,
    elapsed_limit: u64,
    limit: Usage,
    used: Usage,
}
impl TurnBudget {
    pub fn new(now: u64, elapsed_limit: u64, limit: Usage) -> Result<Self, Error> {
        if elapsed_limit == 0 || limit.count == 0 || limit.bytes == 0 {
            return Err(Error::InvalidConfig);
        }
        Ok(Self {
            start: now,
            last: now,
            elapsed_limit,
            limit,
            used: Usage::default(),
        })
    }
    pub fn charge(&mut self, observed_now: u64, bytes: u64) -> Result<(), Error> {
        if observed_now < self.last {
            return Err(Error::ClockRegression);
        }
        self.last = observed_now;
        if observed_now - self.start >= self.elapsed_limit {
            return Err(Error::Capacity);
        }
        self.used = self.used.add(bytes, self.limit)?;
        Ok(())
    }
    pub fn used(&self) -> Usage {
        self.used
    }
    pub fn elapsed(&mut self, observed_now: u64) -> Result<u64, Error> {
        if observed_now < self.last {
            return Err(Error::ClockRegression);
        }
        self.last = observed_now;
        Ok(observed_now - self.start)
    }
}
