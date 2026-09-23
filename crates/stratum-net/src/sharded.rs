//! One actual ring and durable shard owner per selected allowed logical CPU.
//! Single-shot is an independent native gate; final multishot qualification is separate.
#[allow(unsafe_code)]
mod platform;
mod transport;
mod wake;
use super::{Backend, Config, Connection, Counters, Stats, ingress::Ingress};
use std::{
    collections::BTreeMap,
    io,
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use stratum_protocol::{self as wire, DELETE, Frame, GET, MAX_FRAME, PUT, Status};
use stratum_shard::{
    deferred::Deferred,
    durable::{Prepared, ShardStore},
    routing::{self, Operation, Outcome, Owner, Router},
};
use transport::{Kind, Transport};
use wake::Signal;
const CHUNK: usize = 65536;
#[derive(Clone, Copy, Debug)]
pub enum Mode {
    SingleShot,
    Multishot,
}
/// One result per foreground owner. Timing is synchronous backend wall time.
#[derive(Default, Debug)]
pub struct Report {
    pub cpu: u32,
    pub accepted: u64,
    pub executed: u64,
    pub sent: u64,
    pub wake_completions: u64,
    pub signal_write_attempts: u64,
    pub submit_calls: u64,
    pub backend_ns: u128,
    pub max_backend_ns: u128,
    pub peak_response_reservations: usize,
    pub peak_connections_including_closing: usize,
    pub retired_replies: u64,
    pub background_failures: usize,
}
/// Loopback laboratory server. Diagnostic per-owner listeners deterministically
/// target wrong ingress; shared mode clones a common accept listener across rings.
pub struct Server {
    addresses: Vec<SocketAddr>,
    cpus: Vec<u32>,
    router: Router,
    stop: Arc<AtomicBool>,
    signals: Vec<Arc<Signal>>,
    workers: Vec<JoinHandle<io::Result<Report>>>,
    stats: Arc<Counters>,
    routing_full: Arc<AtomicU64>,
}
impl Server {
    pub fn start(
        path: impl AsRef<Path>,
        count: usize,
        mode: Mode,
        config: Config,
        diagnostic_listeners: bool,
    ) -> io::Result<Self> {
        let inbox = config.connections;
        Self::start_with_inbox(path, count, mode, config, diagnostic_listeners, inbox)
    }
    /// Tiny inboxes expose pre-admission backpressure without altering connection limits.
    pub fn start_with_inbox(
        path: impl AsRef<Path>,
        count: usize,
        mode: Mode,
        config: Config,
        diagnostic_listeners: bool,
        inbox: usize,
    ) -> io::Result<Self> {
        config.validate()?;
        if config.connections > 31 {
            return Err(io::Error::other(
                "native shard bound is 31 closing-inclusive connections per owner",
            ));
        }
        let cpus = stratum_shard::cpu::select(&platform::allowed()?, count, None)?;
        let limits = routing::Config {
            shards: count,
            ingresses: count,
            inbox,
            credits: config.connections,
            connections: config.connections,
        };
        limits.validate().map_err(err)?;
        // Validate all configuration before any persistent initialization.
        let stores = Prepared::open(path, limits, &cpus, 4096)?.into_shards();
        Self::start_stores(
            cpus,
            mode,
            config,
            diagnostic_listeners,
            inbox,
            stores
                .into_iter()
                .map(|s| Storage::Durable(Box::new(s)))
                .collect(),
        )
    }
    /// Owner-local application fixture. No shared execution mutex and no durable
    /// database-identity guarantee. Ordinary conformance fixtures use two owners.
    pub fn start_factory(
        count: usize,
        mode: Mode,
        config: Config,
        mut factory: impl FnMut(usize) -> io::Result<Box<dyn Backend>>,
    ) -> io::Result<Self> {
        config.validate()?;
        if config.connections > 31 {
            return Err(io::Error::other(
                "31 closing-inclusive connections per owner maximum",
            ));
        }
        let cpus = stratum_shard::cpu::select(&platform::allowed()?, count, None)?;
        routing::Config {
            shards: count,
            ingresses: count,
            inbox: config.connections,
            credits: config.connections,
            connections: config.connections,
        }
        .validate()
        .map_err(err)?;
        let stores = (0..count)
            .map(|i| factory(i).map(Storage::Application))
            .collect::<io::Result<Vec<_>>>()?;
        Self::start_stores(
            cpus,
            mode,
            config.clone(),
            false,
            config.connections,
            stores,
        )
    }
    /// Explicit single-owner fixture for Held/Recorded/Failure backends.
    pub fn start_backend<B: Backend>(mode: Mode, backend: B, config: Config) -> io::Result<Self> {
        let mut backend = Some(backend);
        Self::start_factory(1, mode, config, |_| {
            Ok(Box::new(backend.take().expect("single owner")))
        })
    }
    fn start_stores(
        cpus: Vec<u32>,
        mode: Mode,
        config: Config,
        diagnostic_listeners: bool,
        inbox: usize,
        stores: Vec<Storage>,
    ) -> io::Result<Self> {
        let count = cpus.len();
        let limits = routing::Config {
            shards: count,
            ingresses: count,
            inbox,
            credits: config.connections,
            connections: config.connections,
        };
        let stats = Arc::new(Counters::default());
        let routing_full = Arc::new(AtomicU64::new(0));
        let admission = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let mut signals = Vec::new();
        let mut receivers = Vec::new();
        for _ in 0..count {
            let (signal, receiver) = Signal::pair()?;
            signals.push(signal);
            receivers.push(receiver);
        }
        let wakes: Vec<routing::Wake> = signals
            .iter()
            .map(|signal| {
                let s = Arc::clone(signal);
                Arc::new(move || s.notify()) as routing::Wake
            })
            .collect();
        let (router, owners) = Router::with_wakes(limits, wakes.clone(), wakes).map_err(err)?;
        let shared = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let mut result = Self {
            addresses: Vec::new(),
            cpus: cpus.clone(),
            router: router.clone(),
            stop: Arc::clone(&stop),
            signals,
            workers: Vec::new(),
            stats: Arc::clone(&stats),
            routing_full: Arc::clone(&routing_full),
        };
        let (ready_tx, ready_rx) = mpsc::channel();
        for (index, ((owner, storage), receiver)) in
            owners.into_iter().zip(stores).zip(receivers).enumerate()
        {
            let listener = if diagnostic_listeners {
                TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?
            } else {
                shared.try_clone()?
            };
            result.addresses.push(listener.local_addr()?);
            let ready = ready_tx.clone();
            let stats = Arc::clone(&stats);
            let routing_full = Arc::clone(&routing_full);
            let admission = Arc::clone(&admission);
            let stop = Arc::clone(&stop);
            let router = router.clone();
            let signal = Arc::clone(&result.signals[index]);
            let config = config.clone();
            let cpu = cpus[index];
            result.workers.push(
                thread::Builder::new()
                    .name(format!("stratum-shard-cpu-{cpu}"))
                    .spawn(move || {
                        let initialize = || -> io::Result<_> {
                            let affinity = platform::Affinity::pin(cpu)?;
                            let ring = Transport::new(matches!(mode, Mode::Multishot))?;
                            let deferred =
                                Deferred::new(router.clone(), index, config.connections, MAX_FRAME)
                                    .map_err(err)?;
                            Ok((affinity, ring, deferred))
                        };
                        let (mut affinity, ring, deferred) = match initialize() {
                            Ok(v) => {
                                let _ = ready.send(Ok(()));
                                v
                            }
                            Err(e) => {
                                let _ = ready.send(Err(e.to_string()));
                                return Err(e);
                            }
                        };
                        let mut driver = Driver {
                            stats,
                            routing_full,
                            admission,
                            owner,
                            storage: Some(storage),
                            router,
                            stop,
                            signal,
                            receiver,
                            listener,
                            config,
                            ring,
                            deferred,
                            connections: BTreeMap::new(),
                            operations: BTreeMap::new(),
                            accepting: false,
                            wake_token: None,
                            report: Report {
                                cpu,
                                ..Report::default()
                            },
                        };
                        let outcome = driver.run();
                        let cleanup = driver.finish();
                        let restore = affinity.restore();
                        outcome?;
                        cleanup?;
                        restore?;
                        Ok(driver.report)
                    })?,
            );
        }
        drop(ready_tx);
        for _ in 0..count {
            ready_rx.recv().map_err(err)?.map_err(io::Error::other)?;
        }
        Ok(result)
    }
    pub fn routing_full_retries(&self) -> u64 {
        self.routing_full.load(Ordering::Relaxed)
    }
    pub fn stats(&self) -> Stats {
        self.stats.snapshot()
    }
    pub fn shutdown_stats(mut self) -> io::Result<Stats> {
        self.finish()?;
        Ok(self.stats())
    }
    /// Caller deadline retains all handles and backend/lease owners on timeout.
    pub fn shutdown_timeout(&mut self, timeout: Duration) -> io::Result<Stats> {
        self.stop.store(true, Ordering::Release);
        self.router.stop();
        let start = Instant::now();
        while self.workers.iter().any(|j| !j.is_finished()) {
            if start.elapsed() >= timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "backend still owned; retry shutdown",
                ));
            }
            thread::sleep(Duration::from_millis(1).min(timeout.saturating_sub(start.elapsed())));
        }
        self.finish()?;
        Ok(self.stats())
    }
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }
    pub fn cpus(&self) -> &[u32] {
        &self.cpus
    }
    pub fn shutdown(mut self) -> io::Result<Vec<Report>> {
        self.finish()
    }
    fn finish(&mut self) -> io::Result<Vec<Report>> {
        self.stop.store(true, Ordering::Release);
        self.router.stop();
        for signal in &self.signals {
            signal.notify();
        }
        let mut reports = Vec::new();
        let mut error = None;
        for worker in self.workers.drain(..) {
            match worker.join() {
                Ok(Ok(report)) => reports.push(report),
                Ok(Err(e)) => error = Some(e),
                Err(_) => error = Some(io::Error::other("native shard owner panicked")),
            }
        }
        if let Some(e) = error {
            Err(e)
        } else {
            Ok(reports)
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}
fn err(e: impl std::fmt::Debug) -> io::Error {
    io::Error::other(format!("{e:?}"))
}
fn retry(result: i32) -> bool {
    matches!(result, -4 | -11 | -105)
}
struct Active {
    connection: Connection,
    identity: routing::Connection,
    ingress: Ingress,
    closed: bool,
    reading: bool,
    writing: bool,
    command: u8,
    response_status: Status,
}
enum Storage {
    Durable(Box<ShardStore>),
    Application(Box<dyn Backend>),
}
impl Storage {
    fn execute(&mut self, id: u64, operation: Operation) -> Outcome {
        match self {
            Self::Durable(store) => store.execute(operation),
            Self::Application(backend) => {
                let (command, key, value) = match &operation {
                    Operation::Get(k) => (GET, &**k, &[][..]),
                    Operation::Put(k, v) => (PUT, &**k, &**v),
                    Operation::Delete(k) => (DELETE, &**k, &[][..]),
                };
                let reply = backend.execute(Frame {
                    id,
                    command,
                    status: Status::Success,
                    key,
                    value,
                });
                Outcome::Application {
                    status: reply.status,
                    value: reply.value.into_boxed_slice(),
                }
            }
        }
    }
    fn shutdown(self) -> usize {
        match self {
            Self::Durable(s) => s.shutdown().failures.len(),
            Self::Application(_) => 0,
        }
    }
}
struct Driver {
    stats: Arc<Counters>,
    routing_full: Arc<AtomicU64>,
    admission: Arc<AtomicUsize>,
    owner: Owner,
    storage: Option<Storage>,
    router: Router,
    stop: Arc<AtomicBool>,
    signal: Arc<Signal>,
    receiver: TcpStream,
    listener: TcpListener,
    config: Config,
    ring: Transport,
    deferred: Deferred,
    connections: BTreeMap<usize, Active>,
    operations: BTreeMap<u64, (routing::Connection, Kind)>,
    accepting: bool,
    wake_token: Option<u64>,
    report: Report,
}
impl Driver {
    fn close(&mut self, c: routing::Connection) -> io::Result<()> {
        if let Some(active) = self.connections.get_mut(&c.slot)
            && !active.closed
        {
            active.closed = true;
            self.stats.closed.fetch_add(1, Ordering::Relaxed);
            let _ = active.connection.socket.shutdown(Shutdown::Both);
            active.ingress = Ingress::new(0);
            let n = active.connection.input.bytes().len();
            active.connection.input.consume(n);
            self.deferred.close(c).map_err(err)?;
        }
        Ok(())
    }
    fn run(&mut self) -> io::Result<()> {
        let mut drain_since = None;
        loop {
            if self.signal.failed.load(Ordering::Acquire) {
                return Err(io::Error::other(
                    "private wake notification failed after admission",
                ));
            }
            if self.stop.load(Ordering::Acquire) {
                self.router.stop();
            }
            let mut progress = false;
            // Wake admission precedes all client SQEs. Never block while it is unarmed.
            if self.wake_token.is_none() {
                match self.ring.wake(self.receiver.try_clone()?) {
                    Ok(token) => {
                        self.wake_token = Some(token);
                        progress = true
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                }
            }
            for _ in 0..self.config.request_budget {
                let storage = self.storage.as_mut().expect("running store");
                let report = &mut self.report;
                if !self.owner.try_run_with_token(&mut |token, op| {
                    let start = Instant::now();
                    #[cfg(test)]
                    tests::hold_before_storage(&op);
                    let result = storage.execute(token.request_id, op);
                    self.stats.executed.fetch_add(1, Ordering::Relaxed);
                    let elapsed = start.elapsed().as_nanos();
                    report.executed += 1;
                    report.backend_ns += elapsed;
                    report.max_backend_ns = report.max_backend_ns.max(elapsed);
                    result
                }) {
                    break;
                }
                progress = true;
            }
            if !self.owner.healthy() {
                self.stop.store(true, Ordering::Release);
                self.router.stop();
            }
            progress |= self.deferred.collect().map_err(err)? != 0;
            let stopping = self.stop.load(Ordering::Acquire);
            if !self.accepting && !stopping {
                match self.ring.accept(self.listener.try_clone()?) {
                    Ok(_) => {
                        self.accepting = true;
                        progress = true
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                }
            }
            let ids: Vec<_> = self.connections.values().map(|a| a.identity).collect();
            for c in ids {
                if !self.deferred.contains(c) {
                    self.connections.remove(&c.slot);
                    self.admission.fetch_sub(1, Ordering::Relaxed);
                    continue;
                }
                if self.connections[&c.slot].closed {
                    continue;
                }
                if !stopping {
                    // Full copied chunks stay charged until their final prefix is consumed.
                    let active = self.connections.get_mut(&c.slot).expect("known connection");
                    while !active.ingress.is_empty() && active.connection.input.remaining() != 0 {
                        let bytes = active
                            .ingress
                            .prefix(active.connection.input.remaining())
                            .expect("chunk");
                        let n = bytes.len();
                        active.connection.input.push(bytes).map_err(err)?;
                        self.stats.peak_input.fetch_max(
                            active.connection.input.bytes().len() as u64,
                            Ordering::Relaxed,
                        );
                        active.ingress.consume(n);
                        progress = true;
                    }
                    if self.deferred.is_idle(c).map_err(err)? {
                        let parsed = match wire::decode(active.connection.input.bytes()) {
                            Ok(parsed) => parsed,
                            Err(_) => {
                                self.close(c)?;
                                continue;
                            }
                        };
                        if let Some((frame, n)) = parsed {
                            if frame.command & 128 != 0 {
                                self.close(c)?;
                                continue;
                            }
                            let command = frame.command;
                            let accepted = if matches!(command, GET | PUT | DELETE) {
                                let op = match command {
                                    GET => Operation::Get(frame.key.into()),
                                    PUT => Operation::Put(frame.key.into(), frame.value.into()),
                                    DELETE => Operation::Delete(frame.key.into()),
                                    _ => unreachable!(),
                                };
                                match self.deferred.submit(c, frame.id, op) {
                                    Ok(()) => true,
                                    Err(e)
                                        if matches!(
                                            e.reason,
                                            routing::Rejection::Full | routing::Rejection::Busy
                                        ) =>
                                    {
                                        if e.reason == routing::Rejection::Full {
                                            self.routing_full.fetch_add(1, Ordering::Relaxed);
                                        }
                                        false
                                    }
                                    Err(e)
                                        if e.reason == routing::Rejection::Stopped
                                            && self.stop.load(Ordering::Acquire) =>
                                    {
                                        false
                                    }
                                    Err(e) => return Err(err(e.reason)),
                                }
                            } else {
                                self.deferred
                                    .local_reply(c, frame.id, Outcome::Value(None))
                                    .map_err(err)?;
                                self.stats.executed.fetch_add(1, Ordering::Relaxed);
                                true
                            };
                            if accepted {
                                active.command = command;
                                active.connection.input.consume(n);
                                progress = true;
                            }
                        }
                    }
                }
                if let Some(reply) = self.deferred.ready(c).map_err(err)? {
                    let command = self.connections[&c.slot].command;
                    let (status, value) = wire_outcome(command, &reply.outcome);
                    let bytes = wire::encode(Frame {
                        id: reply.token.request_id,
                        command: command | 128,
                        status,
                        key: b"",
                        value,
                    })
                    .map_err(err)?;
                    self.connections
                        .get_mut(&c.slot)
                        .expect("connection")
                        .response_status = status;
                    self.stats
                        .peak_output
                        .fetch_max(bytes.len() as u64, Ordering::Relaxed);
                    self.deferred
                        .set_output(c, bytes.into_boxed_slice())
                        .map_err(err)?;
                    progress = true;
                }
                let active = self.connections.get_mut(&c.slot).expect("known connection");
                if !active.writing
                    && let Some(bytes) = self.deferred.output(c).map_err(err)?
                {
                    let bytes: Box<[u8]> =
                        bytes[..bytes.len().min(self.config.io_budget).min(CHUNK)].into();
                    let count = bytes.len();
                    match self.ring.send(active.connection.socket.try_clone()?, bytes) {
                        Ok(token) => {
                            self.deferred.send_started(c, count).map_err(err)?;
                            active.writing = true;
                            self.operations.insert(token, (c, Kind::Send));
                            progress = true
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err(e) => return Err(e),
                    }
                }
                if !stopping
                    && !active.reading
                    && !active.connection.eof
                    && active.ingress.is_empty()
                    && active.connection.input.remaining() != 0
                    && self.deferred.is_idle(c).map_err(err)?
                    && self.ring.available() != 0
                {
                    let bytes = active
                        .connection
                        .input
                        .remaining()
                        .min(self.config.io_budget)
                        .min(CHUNK);
                    match self
                        .ring
                        .receive(active.connection.socket.try_clone()?, bytes)
                    {
                        Ok(token) => {
                            self.deferred.receive_started(c).map_err(err)?;
                            active.reading = true;
                            self.operations.insert(token, (c, Kind::Recv));
                            progress = true
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err(e) => return Err(e),
                    }
                }
                if (active.connection.eof
                    && active.ingress.is_empty()
                    && !active.connection.buffered()
                    && self.deferred.is_idle(c).map_err(err)?)
                    || active.connection.last.elapsed() >= self.config.idle
                {
                    self.close(c)?;
                }
            }
            if stopping && !self.owner.has_work() && self.deferred.awaiting() == 0 {
                let start = drain_since.get_or_insert_with(Instant::now);
                if self.deferred.usage().reserved_bytes == 0
                    || start.elapsed() >= self.config.idle.min(Duration::from_millis(250))
                {
                    break;
                }
            } else {
                drain_since = None;
            }
            self.report.peak_response_reservations = self
                .report
                .peak_response_reservations
                .max(self.deferred.usage().reserved_bytes);
            self.report.peak_connections_including_closing = self
                .report
                .peak_connections_including_closing
                .max(self.connections.len());
            self.stats
                .peak_ring_bytes
                .fetch_max(self.ring.buffer_bytes() as u64, Ordering::Relaxed);
            self.stats.peak_ingress_bytes.fetch_max(
                self.connections
                    .values()
                    .map(|a| a.ingress.charged() as u64)
                    .sum(),
                Ordering::Relaxed,
            );
            self.ring.submit(false).or_else(|e| {
                if e.kind() == io::ErrorKind::Interrupted {
                    Ok(0)
                } else {
                    Err(e)
                }
            })?;
            let mut recycle = Vec::new();
            let mut completions = 0;
            for _ in 0..256 {
                let Some(done) = self.ring.completion(self.wake_token)? else {
                    break;
                };
                completions += 1;
                progress = true;
                if let Some(id) = done.buffer {
                    recycle.push(id);
                }
                match done.kind {
                    Kind::Wake => {
                        if Some(done.token) != self.wake_token || done.more {
                            return Err(io::Error::other("unexpected wake completion"));
                        }
                        self.wake_token = None;
                        self.signal.observed();
                        self.report.wake_completions += 1;
                        if done.result <= 0 {
                            return Err(io::Error::other("private wake EOF/error"));
                        }
                    }
                    Kind::Accept => {
                        self.accepting = false;
                        if let Some(socket) = done.accepted {
                            let retired: Vec<_> = self
                                .connections
                                .iter()
                                .filter(|(_, a)| !self.deferred.contains(a.identity))
                                .map(|(&slot, _)| slot)
                                .collect();
                            for slot in retired {
                                self.connections.remove(&slot);
                                self.admission.fetch_sub(1, Ordering::Relaxed);
                            }
                            // Prepare fallible socket state before taking admission credit.
                            socket.set_nonblocking(false)?;
                            let connection = Connection::new(socket, &self.config)?;
                            if stopping
                                || self
                                    .admission
                                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                        (n < self.config.connections).then_some(n + 1)
                                    })
                                    .is_err()
                            {
                                self.stats.rejected.fetch_add(1, Ordering::Relaxed);
                                drop(connection);
                                continue;
                            }
                            let c = match self.deferred.connect() {
                                Ok(c) => c,
                                Err(e) => {
                                    self.admission.fetch_sub(1, Ordering::Relaxed);
                                    return Err(err(e));
                                }
                            };
                            self.connections.insert(
                                c.slot,
                                Active {
                                    connection,
                                    identity: c,
                                    ingress: Ingress::new(2 * CHUNK),
                                    closed: false,
                                    reading: false,
                                    writing: false,
                                    command: 0,
                                    response_status: Status::Success,
                                },
                            );
                            self.report.accepted += 1;
                            self.stats.accepted.fetch_add(1, Ordering::Relaxed);
                        } else if !retry(done.result) {
                            return Err(io::Error::from_raw_os_error(-done.result));
                        }
                    }
                    Kind::Recv | Kind::Send => {
                        let &(c, kind) = self
                            .operations
                            .get(&done.token)
                            .ok_or_else(|| io::Error::other("unknown connection CQE"))?;
                        if kind != done.kind {
                            return Err(io::Error::other("CQE kind mismatch"));
                        }
                        if !done.more {
                            self.operations.remove(&done.token);
                        }
                        let active = self
                            .connections
                            .get_mut(&c.slot)
                            .ok_or_else(|| io::Error::other("closing generation lost"))?;
                        if active.identity != c {
                            return Err(io::Error::other("stale generation"));
                        }
                        if kind == Kind::Recv {
                            if !done.more {
                                active.reading = false;
                                self.deferred.receive_terminal(c).map_err(err)?;
                            }
                            if !active.closed {
                                if done.result == 0 {
                                    active.connection.eof = true;
                                }
                                if done.result > 0 {
                                    self.stats
                                        .read_bytes
                                        .fetch_add(done.result as u64, Ordering::Relaxed);
                                    active.connection.last = Instant::now();
                                    if active.ingress.push(done.bytes).is_err() {
                                        self.stats
                                            .ingress_overload_closes
                                            .fetch_add(1, Ordering::Relaxed);
                                        self.close(c)?;
                                    }
                                } else if done.result < 0 && !retry(done.result) {
                                    self.close(c)?;
                                }
                            }
                        } else {
                            active.writing = false;
                            active.connection.last = Instant::now();
                            self.deferred
                                .send_completed(
                                    c,
                                    (done.result > 0).then_some(done.result as usize),
                                )
                                .map_err(err)?;
                            if done.result > 0 {
                                self.stats
                                    .sent_bytes
                                    .fetch_add(done.result as u64, Ordering::Relaxed);
                            }
                            if done.result > 0 && self.deferred.is_idle(c).unwrap_or(false) {
                                self.report.sent += 1;
                                self.stats.sent.fetch_add(1, Ordering::Relaxed);
                                match active.response_status {
                                    Status::Success => {
                                        self.stats.success.fetch_add(1, Ordering::Relaxed);
                                        if matches!(active.command, PUT | DELETE) {
                                            self.stats.mutations.fetch_add(1, Ordering::Relaxed);
                                        }
                                    }
                                    Status::NotFound => {
                                        self.stats.not_found.fetch_add(1, Ordering::Relaxed);
                                    }
                                    _ => {
                                        self.stats.errors.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                            if done.result == 0 || (done.result < 0 && !retry(done.result)) {
                                self.close(c)?;
                            }
                        }
                    }
                }
            }
            for id in recycle {
                self.ring.recycle(id)?;
            }
            // Active connection timeout policy retains baseline polling; genuinely idle
            // owners block in enter and can only resume from an actual CQE (including wake).
            if !progress
                && completions < 256
                && !self.owner.has_work()
                && self.connections.is_empty()
                && self.wake_token.is_some()
                && !stopping
            {
                self.ring.submit(true).or_else(|e| {
                    if e.kind() == io::ErrorKind::Interrupted {
                        Ok(0)
                    } else {
                        Err(e)
                    }
                })?;
            } else if !progress {
                thread::sleep(Duration::from_micros(100));
            }
        }
        Ok(())
    }
    fn finish(&mut self) -> io::Result<()> {
        // On fatal exit stop all admission; retain/dispose every admitted command once.
        self.stop.store(true, Ordering::Release);
        self.router.stop();
        let ids: Vec<_> = self.connections.values().map(|a| a.identity).collect();
        for c in ids {
            self.close(c)?;
        }
        while self.owner.try_run_with_token(&mut |token, op| {
            self.storage
                .as_mut()
                .expect("store")
                .execute(token.request_id, op)
        }) {}
        self.signal.close();
        let ring = self.ring.shutdown();
        self.admission
            .fetch_sub(self.connections.len(), Ordering::Relaxed);
        self.connections.clear();
        self.report.submit_calls = self.ring.enters;
        self.report.signal_write_attempts = self.signal.writes.load(Ordering::Relaxed);
        self.report.retired_replies = self.deferred.usage().retired;
        let failures = self.storage.take().expect("store").shutdown();
        self.report.background_failures = failures;
        ring?;
        if !self.owner.healthy() || failures != 0 {
            return Err(io::Error::other("storage owner shutdown failure"));
        }
        Ok(())
    }
}
fn wire_outcome(command: u8, outcome: &Outcome) -> (Status, &[u8]) {
    if !matches!(command, GET | PUT | DELETE) {
        return (Status::UnknownCommand, b"");
    }
    use stratum_background::Error as B;
    use stratum_engine::Error as E;
    use stratum_wal::Error as W;
    match outcome {
        Outcome::Application { status, value } => (*status, value),
        Outcome::Written(_) => (Status::Success, b""),
        Outcome::Value(Some(value)) => (Status::Success, value),
        Outcome::Value(None) => (Status::NotFound, b""),
        Outcome::OwnerFailed => (Status::Indeterminate, b""),
        Outcome::Storage(error) => (
            match error {
                B::Backpressure
                | B::MaintenancePending
                | B::Stopped
                | B::Maintenance(_)
                | B::Worker(_) => Status::Rejected,
                B::Engine(E::Indeterminate(_) | E::Wal(W::Indeterminate { .. })) => {
                    Status::Indeterminate
                }
                B::Engine(
                    E::Poisoned
                    | E::Flushing
                    | E::Limit(_)
                    | E::Locked
                    | E::Wal(
                        W::Admission(_)
                        | W::Encoding(_)
                        | W::Poisoned
                        | W::InvalidLimits
                        | W::Locked,
                    ),
                ) => Status::Rejected,
                _ => Status::Failure,
            },
            b"",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::time::{SystemTime, UNIX_EPOCH};
    fn path(label: &str) -> std::path::PathBuf {
        let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scratch");
        std::fs::create_dir_all(&root).unwrap();
        root.join(format!(
            "sharded-native-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
    fn client(address: SocketAddr) -> TcpStream {
        let s = TcpStream::connect(address).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        s
    }
    fn request(command: u8, id: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
        wire::encode(Frame {
            command,
            id,
            status: Status::Success,
            key,
            value,
        })
        .unwrap()
    }
    fn response(socket: &mut TcpStream) -> (u64, Status, Vec<u8>) {
        let mut bytes = vec![0; wire::HEADER];
        socket.read_exact(&mut bytes).unwrap();
        // Wire length is checked by the authoritative decoder after bounded read.
        let total = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        assert!((wire::HEADER..=MAX_FRAME).contains(&total));
        bytes.resize(total, 0);
        socket.read_exact(&mut bytes[wire::HEADER..]).unwrap();
        let (frame, n) = wire::decode(&bytes).unwrap().unwrap();
        assert_eq!(n, total);
        (frame.id, frame.status, frame.value.to_vec())
    }
    fn start(mode: Mode, label: &str) -> Server {
        Server::start(
            path(label),
            2,
            mode,
            Config {
                connections: 4,
                idle: Duration::from_secs(3),
                ..Config::default()
            },
            true,
        )
        .unwrap()
    }
    #[test]
    fn native_single_wrong_ingress_idle_owner_wakeup_and_reopen() {
        let path = path("wrong-owner");
        let server = Server::start(
            &path,
            2,
            Mode::SingleShot,
            Config {
                connections: 4,
                ..Config::default()
            },
            true,
        )
        .unwrap();
        let allowed = platform::allowed().unwrap();
        assert!(server.cpus().iter().all(|cpu| allowed.contains(cpu)));
        assert_ne!(server.cpus()[0], server.cpus()[1]);
        assert_eq!(routing::stable_hash(b"a") % 2, 0);
        // No connection ever reaches owner0 before first ACK: only queued work plus private wake bytes.
        let mut wrong = client(server.addresses()[1]);
        wrong.write_all(&request(PUT, 1, b"a", b"durable")).unwrap();
        assert_eq!(response(&mut wrong), (1, Status::Success, vec![]));
        let mut other = client(server.addresses()[0]);
        other.write_all(&request(GET, 2, b"a", b"")).unwrap();
        assert_eq!(
            response(&mut other),
            (2, Status::Success, b"durable".to_vec())
        );
        let reports = server.shutdown().unwrap();
        assert_eq!(reports.len(), 2);
        assert!(reports[0].wake_completions > 0);
        assert!(reports[0].executed >= 2);
        assert!(reports.iter().all(|r| r.background_failures == 0));
        let reopened = Server::start(
            &path,
            2,
            Mode::SingleShot,
            Config {
                connections: 4,
                ..Config::default()
            },
            true,
        )
        .unwrap();
        let mut c = client(reopened.addresses()[1]);
        c.write_all(&request(GET, 3, b"a", b"")).unwrap();
        assert_eq!(response(&mut c), (3, Status::Success, b"durable".to_vec()));
        reopened.shutdown().unwrap();
    }
    fn pipeline(mode: Mode) {
        let server = start(mode, "pipeline");
        let mut c = client(server.addresses()[1]);
        let mut bytes = Vec::new();
        for i in 0..16u64 {
            bytes.extend(request(PUT, i * 2, b"a", &i.to_le_bytes()));
            bytes.extend(request(GET, i * 2 + 1, b"a", b""));
        }
        for chunk in bytes.chunks(7) {
            c.write_all(chunk).unwrap();
        }
        c.shutdown(Shutdown::Write).unwrap();
        for i in 0..16u64 {
            assert_eq!(response(&mut c), (i * 2, Status::Success, vec![]));
            assert_eq!(
                response(&mut c),
                (i * 2 + 1, Status::Success, i.to_le_bytes().to_vec())
            );
        }
        server.shutdown().unwrap();
    }
    #[test]
    fn native_single_pipeline_fragments_half_close() {
        pipeline(Mode::SingleShot)
    }
    #[test]
    #[ignore = "requires accepted native multishot/provided buffers"]
    fn native_multi_pipeline_fragments_half_close() {
        pipeline(Mode::Multishot)
    }
    #[test]
    fn native_single_malformed_peer_does_not_stop_other_owner() {
        let server = start(Mode::SingleShot, "malformed");
        let mut bad = client(server.addresses()[0]);
        bad.write_all(&[0; wire::HEADER]).unwrap();
        let _ = bad.read(&mut [0]);
        for ingress in 0..2 {
            let mut good = client(server.addresses()[ingress]);
            good.write_all(&request(PUT, 1, b"b", b"ok")).unwrap();
            assert_eq!(response(&mut good).1, Status::Success);
        }
        server.shutdown().unwrap();
    }
    #[test]
    fn native_single_idle_shutdown_after_ack() {
        let server = start(Mode::SingleShot, "shutdown");
        let mut c = client(server.addresses()[1]);
        c.write_all(&request(PUT, 1, b"a", b"ok")).unwrap();
        // ACK proves admission and persistence; shutdown must not wait on idle consumers.
        assert_eq!(response(&mut c).1, Status::Success);
        let started = Instant::now();
        server.shutdown().unwrap();
        assert!(started.elapsed() < Duration::from_secs(4));
    }
    static HOLD_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    static ENTERED: AtomicBool = AtomicBool::new(false);
    static RELEASE: AtomicBool = AtomicBool::new(true);
    pub(super) fn hold_before_storage(operation: &Operation) {
        if operation.key() == b"sharded-held" && matches!(operation, Operation::Put(..)) {
            ENTERED.store(true, Ordering::Release);
            while !RELEASE.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
    #[test]
    fn native_single_shutdown_drains_admitted_unobserved_reply() {
        let _exclusive = HOLD_LOCK.lock().unwrap();
        struct ReleaseOnDrop;
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                RELEASE.store(true, Ordering::Release);
            }
        }
        let path = path("held-shutdown");
        let server = Server::start(
            &path,
            2,
            Mode::SingleShot,
            Config {
                connections: 4,
                ..Config::default()
            },
            true,
        )
        .unwrap();
        let ingress = 1 - (routing::stable_hash(b"sharded-held") % 2) as usize;
        let mut c = client(server.addresses()[ingress]);
        ENTERED.store(false, Ordering::Release);
        RELEASE.store(false, Ordering::Release);
        let release_guard = ReleaseOnDrop;
        c.write_all(&request(PUT, 91, b"sharded-held", b"durable-after-drain"))
            .unwrap();
        let deadline = Instant::now();
        while !ENTERED.load(Ordering::Acquire) {
            assert!(deadline.elapsed() < Duration::from_secs(3));
            thread::sleep(Duration::from_millis(1));
        }
        let shutdown = thread::spawn(move || server.shutdown());
        c.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
        let premature = c.read(&mut [0]);
        drop(release_guard);
        assert!(
            matches!(premature,Err(e) if matches!(e.kind(),io::ErrorKind::WouldBlock|io::ErrorKind::TimedOut))
        );
        c.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        assert_eq!(response(&mut c), (91, Status::Success, vec![]));
        assert!(
            shutdown
                .join()
                .unwrap()
                .unwrap()
                .iter()
                .all(|r| r.background_failures == 0)
        );
        let server = Server::start(
            &path,
            2,
            Mode::SingleShot,
            Config {
                connections: 4,
                ..Config::default()
            },
            true,
        )
        .unwrap();
        let mut c = client(server.addresses()[1 - ingress]);
        c.write_all(&request(GET, 92, b"sharded-held", b""))
            .unwrap();
        assert_eq!(
            response(&mut c),
            (92, Status::Success, b"durable-after-drain".to_vec())
        );
        server.shutdown().unwrap();
    }
    #[test]
    fn native_single_full_inbox_retains_requests_and_unrelated_shard_progresses() {
        let _exclusive = HOLD_LOCK.lock().unwrap();
        struct ReleaseOnDrop;
        impl Drop for ReleaseOnDrop {
            fn drop(&mut self) {
                RELEASE.store(true, Ordering::Release);
            }
        }
        let server = Server::start_with_inbox(
            path("full-skew"),
            2,
            Mode::SingleShot,
            Config {
                connections: 6,
                ..Config::default()
            },
            true,
            1,
        )
        .unwrap();
        let owner = (routing::stable_hash(b"sharded-held") % 2) as usize;
        let ingress = 1 - owner;
        let mut first = client(server.addresses()[ingress]);
        ENTERED.store(false, Ordering::Release);
        RELEASE.store(false, Ordering::Release);
        let release = ReleaseOnDrop;
        first
            .write_all(&request(PUT, 1, b"sharded-held", b"held"))
            .unwrap();
        let start = Instant::now();
        while !ENTERED.load(Ordering::Acquire) {
            assert!(start.elapsed() < Duration::from_secs(3));
            thread::sleep(Duration::from_millis(1));
        }
        let keys: Vec<_> = (0..100u32)
            .map(|n| format!("queued-{n}").into_bytes())
            .filter(|k| routing::stable_hash(k) % 2 == owner as u64)
            .take(2)
            .collect();
        let mut queued: Vec<_> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let mut c = client(server.addresses()[ingress]);
                c.write_all(&request(PUT, 10 + i as u64, k, b"retained"))
                    .unwrap();
                c
            })
            .collect();
        let start = Instant::now();
        while server.routing_full_retries() == 0 {
            assert!(start.elapsed() < Duration::from_secs(3));
            thread::sleep(Duration::from_millis(1));
        }
        let local_key = (0..100u32)
            .map(|n| format!("local-{n}").into_bytes())
            .find(|k| routing::stable_hash(k) % 2 == ingress as u64)
            .unwrap();
        let mut healthy = client(server.addresses()[ingress]);
        healthy
            .write_all(&request(GET, 77, &local_key, b""))
            .unwrap();
        assert_eq!(response(&mut healthy), (77, Status::NotFound, vec![]));
        drop(release);
        assert_eq!(response(&mut first).1, Status::Success);
        for (i, c) in queued.iter_mut().enumerate() {
            assert_eq!(response(c), (10 + i as u64, Status::Success, vec![]));
        }
        for (i, k) in keys.iter().enumerate() {
            healthy
                .write_all(&request(GET, 90 + i as u64, k, b""))
                .unwrap();
            assert_eq!(
                response(&mut healthy),
                (90 + i as u64, Status::Success, b"retained".to_vec())
            );
        }
        assert!(
            server
                .shutdown()
                .unwrap()
                .iter()
                .all(|r| r.background_failures == 0)
        );
    }
    #[test]
    fn native_factory_failure_drops_created_owners_before_threads() {
        struct CountDrop(Arc<AtomicUsize>);
        impl Backend for CountDrop {
            fn execute(&mut self, _: Frame<'_>) -> super::super::Reply {
                unreachable!()
            }
        }
        impl Drop for CountDrop {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let drops = Arc::new(AtomicUsize::new(0));
        let result = Server::start_factory(2, Mode::SingleShot, Config::default(), |i| {
            if i == 1 {
                Err(io::Error::other("injected second factory failure"))
            } else {
                Ok(Box::new(CountDrop(Arc::clone(&drops))))
            }
        });
        assert!(result.is_err());
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        let mut calls = 0;
        assert!(
            Server::start_factory(0, Mode::SingleShot, Config::default(), |_| {
                calls += 1;
                Err(io::Error::other("must not run"))
            })
            .is_err()
        );
        assert_eq!(calls, 0);
    }
}
