//! Bounded portable blocking and Linux epoll TCP transport laboratory.
//! Memory backend success is VOLATILE. Durable adapters must acknowledge only
//! after their storage publication and persistence boundaries.
use std::{
    collections::VecDeque,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
mod durable;
#[cfg(any(target_os = "linux", test))]
mod ingress;
pub use durable::DurableBackend;
use stratum_protocol::{self as wire, Accumulator, DELETE, Frame, GET, MAX_FRAME, PUT, Status};
#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
mod epoll;
#[cfg(target_os = "linux")]
mod uring;
#[cfg(target_os = "linux")]
mod multishot;

/// Explicit backend outcome, never inferred from transport completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub status: Status,
    pub value: Vec<u8>,
}
impl Reply {
    pub fn status(status: Status) -> Self {
        Self {
            status,
            value: Vec::new(),
        }
    }
}
/// Synchronous serialized owner. Mutation success must follow the advertised
/// backend boundary. Calls must eventually return; socket shutdown cannot cancel
/// a stuck filesystem syscall safely.
pub trait Backend: Send + 'static {
    fn execute(&mut self, request: Frame<'_>) -> Reply;
}
/// Bounded volatile fixture; successful mutations are explicitly volatile.
pub struct MemoryBackend(pub stratum_storage::Store);
impl Default for MemoryBackend {
    fn default() -> Self {
        Self(stratum_storage::Store::new(Default::default()))
    }
}
impl Backend for MemoryBackend {
    fn execute(&mut self, r: Frame<'_>) -> Reply {
        match r.command {
            PUT => match self.0.put(r.key, r.value) {
                Ok(_) => Reply::status(Status::Success),
                Err(_) => Reply::status(Status::Rejected),
            },
            DELETE => match self.0.delete(r.key) {
                Ok(_) => Reply::status(Status::Success),
                Err(_) => Reply::status(Status::Rejected),
            },
            GET => match self.0.get(r.key) {
                Ok(Some(value)) => Reply {
                    status: Status::Success,
                    value,
                },
                Ok(None) => Reply::status(Status::NotFound),
                Err(_) => Reply::status(Status::Rejected),
            },
            _ => Reply::status(Status::UnknownCommand),
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub enum Transport {
    Blocking,
    Epoll,
    Uring,
    Multishot,
}
/// Payload limits, not RSS limits. Fields validated before listener creation.
#[derive(Clone, Debug)]
pub struct Config {
    pub connections: usize,
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub replies: usize,
    pub io_budget: usize,
    pub request_budget: usize,
    pub idle: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            connections: 16,
            input_bytes: MAX_FRAME,
            output_bytes: 2 * MAX_FRAME,
            replies: 32,
            io_budget: 65536,
            request_budget: 32,
            idle: Duration::from_secs(5),
        }
    }
}
impl Config {
    fn validate(&self) -> io::Result<()> {
        let per = self
            .input_bytes
            .checked_add(self.output_bytes)
            .ok_or_else(invalid)?;
        if self.connections == 0
            || self.connections > 128
            || self.input_bytes < MAX_FRAME
            || self.output_bytes < MAX_FRAME
            || per > 4 * 1024 * 1024
            || self
                .connections
                .checked_mul(per)
                .is_none_or(|n| n > 64 * 1024 * 1024)
            || self.replies == 0
            || self.replies > 32
            || self.io_budget == 0
            || self.io_budget > 1024 * 1024
            || self.request_budget == 0
            || self.request_budget > 32
            || self.idle.is_zero()
            || self.idle > Duration::from_secs(60)
        {
            return Err(invalid());
        }
        Ok(())
    }
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid network configuration")
}
#[derive(Default)]
struct Counters {
    executed: AtomicU64,
    sent: AtomicU64,
    success: AtomicU64,
    mutations: AtomicU64,
    accepted: AtomicU64,
    closed: AtomicU64,
    rejected: AtomicU64,
    peak_input: AtomicU64,
    peak_output: AtomicU64,
    read_bytes: AtomicU64,
    sent_bytes: AtomicU64,
    not_found: AtomicU64,
    errors: AtomicU64,
    peak_ring_bytes: AtomicU64,
    ingress_overload_closes: AtomicU64,
    peak_ingress_bytes: AtomicU64,
}
/// Logical results, counted after a complete response send (not TCP peer ACK).
#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub executed: u64,
    pub responses_sent: u64,
    pub success_sent: u64,
    pub mutation_success_sent: u64,
    pub accepted: u64,
    pub closed: u64,
    pub connection_rejected: u64,
    pub peak_input: u64,
    pub peak_output: u64,
    pub read_bytes: u64,
    pub sent_bytes: u64,
    pub not_found_sent: u64,
    pub error_sent: u64,
    /// Additional owned io_uring RX/TX payload; zero for synchronous transports.
    pub peak_ring_bytes: u64,
    /// Multishot per-peer staging overflow closes, separate from idle/malformed closes.
    pub ingress_overload_closes: u64,
    /// Full allocation charge of owned multishot ingress copies (excludes CQ transient).
    pub peak_ingress_bytes: u64,
}
impl Counters {
    fn snapshot(&self) -> Stats {
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        Stats {
            executed: get(&self.executed),
            responses_sent: get(&self.sent),
            success_sent: get(&self.success),
            mutation_success_sent: get(&self.mutations),
            accepted: get(&self.accepted),
            closed: get(&self.closed),
            connection_rejected: get(&self.rejected),
            peak_input: get(&self.peak_input),
            peak_output: get(&self.peak_output),
            read_bytes: get(&self.read_bytes),
            sent_bytes: get(&self.sent_bytes),
            not_found_sent: get(&self.not_found),
            error_sent: get(&self.errors),
            peak_ring_bytes: get(&self.peak_ring_bytes),
            ingress_overload_closes: get(&self.ingress_overload_closes),
            peak_ingress_bytes: get(&self.peak_ingress_bytes),
        }
    }
}
/// Running loopback-only server. Drop requests stop and joins the owner.
pub struct Server {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    stats: Arc<Counters>,
    join: Option<JoinHandle<io::Result<()>>>,
}
impl Server {
    pub fn start<B: Backend>(transport: Transport, backend: B, config: Config) -> io::Result<Self> {
        config.validate()?;
        #[cfg(not(target_os = "linux"))]
        if matches!(transport, Transport::Epoll | Transport::Uring | Transport::Multishot) {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "selected transport requires Linux",
            ));
        }
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Counters::default());
        let s = Arc::clone(&stop);
        let c = Arc::clone(&stats);
        let backend: Arc<Mutex<Box<dyn Backend>>> = Arc::new(Mutex::new(Box::new(backend)));
        let join =
            thread::Builder::new()
                .name("stratum-net".into())
                .spawn(move || match transport {
                    Transport::Blocking => blocking(listener, backend, config, s, c),
                    Transport::Uring => {
                        #[cfg(target_os = "linux")]
                        {
                            uring::run(listener, backend, config, s, c)
                        }
                        #[cfg(not(target_os = "linux"))]
                        {
                            unreachable!("validated platform")
                        }
                    }
                    Transport::Multishot => {
                        #[cfg(target_os = "linux")]
                        { multishot::run(listener, backend, config, s, c) }
                        #[cfg(not(target_os = "linux"))]
                        { unreachable!("validated platform") }
                    }
                    Transport::Epoll => {
                        #[cfg(target_os = "linux")]
                        {
                            epoll::run(listener, backend, config, s, c)
                        }
                        #[cfg(not(target_os = "linux"))]
                        {
                            unreachable!("validated platform")
                        }
                    }
                })?;
        Ok(Self {
            address,
            stop,
            stats,
            join: Some(join),
        })
    }
    pub fn address(&self) -> SocketAddr {
        self.address
    }
    pub fn stats(&self) -> Stats {
        self.stats.snapshot()
    }
    /// Stop admission and wait at most `timeout`. On timeout this handle retains
    /// ownership of the running backend and can be polled again. No in-flight
    /// storage buffer is cancelled or freed. Dropping the handle still joins.
    pub fn shutdown_timeout(&mut self, timeout: Duration) -> io::Result<Stats> {
        self.stop.store(true, Ordering::Release);
        let start = Instant::now();
        while self.join.as_ref().is_some_and(|j| !j.is_finished()) {
            if start.elapsed() >= timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "backend still owned; retry shutdown after recovery",
                ));
            }
            thread::sleep(Duration::from_millis(1).min(timeout.saturating_sub(start.elapsed())));
        }
        self.finish()?;
        Ok(self.stats())
    }
    /// Unbounded join convenience; use shutdown_timeout for a caller deadline.
    pub fn shutdown(mut self) -> io::Result<Stats> {
        self.stop.store(true, Ordering::Release);
        self.finish()?;
        Ok(self.stats())
    }
    fn finish(&mut self) -> io::Result<()> {
        if let Some(j) = self.join.take() {
            j.join()
                .map_err(|_| io::Error::other("server thread panicked"))??;
        }
        Ok(())
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = self.finish();
    }
}
struct Pending {
    bytes: Vec<u8>,
    offset: usize,
    success: bool,
    status: Status,
    mutation: bool,
}
struct Connection {
    socket: TcpStream,
    input: Accumulator,
    out: VecDeque<Pending>,
    out_bytes: usize,
    eof: bool,
    last: Instant,
}
impl Connection {
    fn new(socket: TcpStream, c: &Config) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        Ok(Self {
            socket,
            input: Accumulator::new(c.input_bytes).map_err(io::Error::other)?,
            out: VecDeque::new(),
            out_bytes: 0,
            eof: false,
            last: Instant::now(),
        })
    }
    fn room(&self, c: &Config) -> bool {
        self.out.len() < c.replies && self.out_bytes <= c.output_bytes - MAX_FRAME
    }
    fn buffered(&self) -> bool {
        !matches!(wire::decode(self.input.bytes()), Ok(None))
    }
    fn read(&mut self, c: &Config, nonblocking: bool, stats: &Counters) -> io::Result<()> {
        if self.eof || !self.room(c) {
            return Ok(());
        }
        let mut budget = c.io_budget;
        let mut buf = [0; 8192];
        while budget > 0 && self.input.remaining() > 0 {
            let n = buf.len().min(budget).min(self.input.remaining());
            match self.socket.read(&mut buf[..n]) {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(n) => {
                    stats.read_bytes.fetch_add(n as u64, Ordering::Relaxed);
                    self.input.push(&buf[..n]).map_err(io::Error::other)?;
                    stats
                        .peak_input
                        .fetch_max(self.input.bytes().len() as u64, Ordering::Relaxed);
                    self.last = Instant::now();
                    budget -= n;
                    if !nonblocking {
                        break;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    fn process(
        &mut self,
        c: &Config,
        backend: &Mutex<Box<dyn Backend>>,
        stats: &Counters,
    ) -> io::Result<()> {
        for _ in 0..c.request_budget {
            if !self.room(c) {
                break;
            }
            let Some((r, n)) = wire::decode(self.input.bytes()).map_err(io::Error::other)? else {
                break;
            };
            if r.command & 128 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "client sent a response",
                ));
            }
            let reply = if matches!(r.command, PUT | GET | DELETE) {
                backend
                    .lock()
                    .map_err(|_| io::Error::other("backend poisoned"))?
                    .execute(r)
            } else {
                Reply::status(Status::UnknownCommand)
            };
            let success = reply.status == Status::Success;
            let mutation = matches!(r.command, PUT | DELETE);
            let bytes = wire::encode(Frame {
                id: r.id,
                command: r.command | 128,
                status: reply.status,
                key: b"",
                value: &reply.value,
            })
            .map_err(io::Error::other)?;
            stats.executed.fetch_add(1, Ordering::Relaxed);
            self.out_bytes += bytes.len();
            stats
                .peak_output
                .fetch_max(self.out_bytes as u64, Ordering::Relaxed);
            self.out.push_back(Pending {
                bytes,
                offset: 0,
                success,
                status: reply.status,
                mutation,
            });
            self.input.consume(n);
        }
        Ok(())
    }
    fn write(&mut self, c: &Config, stats: &Counters) -> io::Result<()> {
        let mut budget = c.io_budget;
        while budget > 0 {
            let Some(p) = self.out.front_mut() else {
                break;
            };
            match p.send(&mut self.socket, budget) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => {
                    budget -= n;
                    self.record_send(n, stats);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    fn record_send(&mut self, n: usize, stats: &Counters) {
        let p = self
            .out
            .front()
            .expect("send progress has a queued response");
        stats.sent_bytes.fetch_add(n as u64, Ordering::Relaxed);
        self.last = Instant::now();
        if p.offset == p.bytes.len() {
            stats.sent.fetch_add(1, Ordering::Relaxed);
            match p.status {
                Status::Success => {}
                Status::NotFound => {
                    stats.not_found.fetch_add(1, Ordering::Relaxed);
                }
                _ => {
                    stats.errors.fetch_add(1, Ordering::Relaxed);
                }
            }
            if p.success {
                stats.success.fetch_add(1, Ordering::Relaxed);
                if p.mutation {
                    stats.mutations.fetch_add(1, Ordering::Relaxed);
                }
            }
            self.out_bytes -= p.bytes.len();
            self.out.pop_front();
        }
    }
    #[cfg(target_os = "linux")]
    fn ingest(&mut self, bytes: &[u8], stats: &Counters) -> io::Result<()> {
        if bytes.is_empty() {
            self.eof = true;
            return Ok(());
        }
        self.input.push(bytes).map_err(io::Error::other)?;
        stats
            .read_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        stats
            .peak_input
            .fetch_max(self.input.bytes().len() as u64, Ordering::Relaxed);
        self.last = Instant::now();
        Ok(())
    }
    #[cfg(target_os = "linux")]
    fn begin_send(&self, budget: usize) -> Option<Box<[u8]>> {
        let p = self.out.front()?;
        let end = p.bytes.len().min(p.offset.saturating_add(budget));
        Some(p.bytes[p.offset..end].into())
    }
    #[cfg(target_os = "linux")]
    fn finish_send(&mut self, n: usize, stats: &Counters) -> io::Result<()> {
        let p = self
            .out
            .front_mut()
            .ok_or_else(|| io::Error::other("send without response"))?;
        if n == 0 || n > p.bytes.len() - p.offset {
            return Err(io::ErrorKind::WriteZero.into());
        }
        p.offset += n;
        self.record_send(n, stats);
        Ok(())
    }
    fn done(&self, c: &Config) -> bool {
        (self.eof && self.out.is_empty() && !self.buffered()) || self.last.elapsed() >= c.idle
    }
}
fn blocking(
    listener: TcpListener,
    backend: Arc<Mutex<Box<dyn Backend>>>,
    c: Config,
    stop: Arc<AtomicBool>,
    stats: Arc<Counters>,
) -> io::Result<()> {
    let mut workers = Workers {
        handles: Vec::new(),
        stop: Arc::clone(&stop),
    };
    while !stop.load(Ordering::Acquire) {
        let mut i = 0;
        while i < workers.handles.len() {
            if workers.handles[i].is_finished() {
                workers
                    .handles
                    .swap_remove(i)
                    .join()
                    .map_err(|_| io::Error::other("connection worker panicked"))?;
            } else {
                i += 1;
            }
        }
        match listener.accept() {
            Ok((socket, _)) => {
                if workers.handles.len() >= c.connections {
                    stats.rejected.fetch_add(1, Ordering::Relaxed);
                    drop(socket);
                    continue;
                }
                socket.set_read_timeout(Some(Duration::from_millis(10)))?;
                socket.set_write_timeout(Some(Duration::from_millis(10)))?;
                let mut conn = Connection::new(socket, &c)?;
                stats.accepted.fetch_add(1, Ordering::Relaxed);
                let b = Arc::clone(&backend);
                let s = Arc::clone(&stop);
                let stats = Arc::clone(&stats);
                let c = c.clone();
                let close = CountClose(Arc::clone(&stats));
                workers
                    .handles
                    .push(thread::Builder::new().name("stratum-client".into()).spawn(
                        move || {
                            let _close = close;
                            while !s.load(Ordering::Acquire) {
                                if conn
                                    .read(&c, false, &stats)
                                    .and_then(|()| conn.process(&c, &b, &stats))
                                    .and_then(|()| conn.write(&c, &stats))
                                    .is_err()
                                    || conn.done(&c)
                                {
                                    break;
                                }
                            }
                        },
                    )?);
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1))
            }
            Err(e) => return Err(e),
        }
    }
    workers.finish()
}

/// Joining on every return path (including unwind) keeps backend ownership alive.
struct Workers {
    handles: Vec<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}
impl Workers {
    fn finish(&mut self) -> io::Result<()> {
        self.stop.store(true, Ordering::Release);
        let mut failed = false;
        for handle in self.handles.drain(..) {
            failed |= handle.join().is_err();
        }
        if failed {
            Err(io::Error::other("connection worker panicked"))
        } else {
            Ok(())
        }
    }
}
impl Drop for Workers {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

impl Pending {
    fn send(&mut self, writer: &mut impl Write, budget: usize) -> io::Result<usize> {
        let end = self.bytes.len().min(self.offset.saturating_add(budget));
        let n = writer.write(&self.bytes[self.offset..end])?;
        self.offset += n;
        Ok(n)
    }
}
struct CountClose(Arc<Counters>);
impl Drop for CountClose {
    fn drop(&mut self) {
        self.0.closed.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Short {
        calls: usize,
        bytes: Vec<u8>,
    }
    impl Write for Short {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            match self.calls {
                1 => Err(io::ErrorKind::Interrupted.into()),
                3 => Err(io::ErrorKind::WouldBlock.into()),
                _ => {
                    let n = b.len().min(2);
                    self.bytes.extend_from_slice(&b[..n]);
                    Ok(n)
                }
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[test]
    fn short_sends_eintr_eagain_retain_exact_suffix() {
        let mut p = Pending {
            bytes: b"abcdefgh".to_vec(),
            offset: 0,
            success: true,
            status: Status::Success,
            mutation: false,
        };
        let mut w = Short {
            calls: 0,
            bytes: vec![],
        };
        assert_eq!(
            p.send(&mut w, 3).unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
        assert_eq!(p.offset, 0);
        assert_eq!(p.send(&mut w, 3).unwrap(), 2);
        assert_eq!(p.offset, 2);
        assert_eq!(
            p.send(&mut w, 3).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(p.offset, 2);
        while p.offset < p.bytes.len() {
            p.send(&mut w, 3).unwrap();
        }
        assert_eq!(w.bytes, p.bytes);
    }
    #[test]
    fn worker_guard_stops_and_joins_on_early_return() {
        let stop = Arc::new(AtomicBool::new(false));
        let exited = Arc::new(AtomicBool::new(false));
        {
            let mut workers = Workers {
                handles: vec![],
                stop: Arc::clone(&stop),
            };
            let stop = Arc::clone(&stop);
            let exited = Arc::clone(&exited);
            workers.handles.push(thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(1));
                }
                exited.store(true, Ordering::Release);
            }));
        }
        assert!(exited.load(Ordering::Acquire));
    }
}

/// Native fixed-shard service with deferred owned routing.
#[cfg(target_os = "linux")]
pub mod sharded;
