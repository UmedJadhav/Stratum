//! Safe single-shot transport adapter. The private ring crate owns all kernel pointers.
use super::*;
use std::{collections::BTreeMap, net::Shutdown};
use stratum_uring::{Operation, Ring};

// Independent RX/TX headroom: all legal connections fit both directions below32MiB.
const IO_CHUNK: usize = 64 * 1024;

struct Active {
    connection: Connection,
    reading: bool,
    writing: bool,
}
struct Driver {
    ring: Ring,
    connections: BTreeMap<u64, Active>,
    operations: BTreeMap<u64, (u64, bool)>,
    stats: Arc<Counters>,
    next: u64,
    accepting: bool,
    finished: bool,
}
impl Driver {
    fn close(&mut self, id: u64) {
        if let Some(active) = self.connections.remove(&id) {
            // shutdown wakes pending socket operations; their cloned fd/buffer owners
            // stay in Ring until CQE. A closed connection ID is never reused.
            let _ = active.connection.socket.shutdown(Shutdown::Both);
            self.stats.closed.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn finish(&mut self) -> io::Result<()> {
        let ids: Vec<_> = self.connections.keys().copied().collect();
        for id in ids {
            self.close(id);
        }
        let result = self.ring.shutdown(Duration::from_secs(3));
        self.finished = true;
        result
    }
    fn run(
        &mut self,
        listener: TcpListener,
        backend: Arc<Mutex<Box<dyn Backend>>>,
        c: Config,
        stop: Arc<AtomicBool>,
    ) -> io::Result<()> {
        listener.set_nonblocking(false)?;
        let mut stopping_since = None;
        loop {
            if stop.load(Ordering::Acquire) {
                let started = stopping_since.get_or_insert_with(Instant::now);
                // Preserve replies from a backend that completed during a stop request.
                // Slow peers cannot make socket-only shutdown wait without a deadline.
                if self
                    .connections
                    .values()
                    .all(|a| a.connection.out.is_empty())
                    || started.elapsed() >= c.idle.min(Duration::from_millis(250))
                {
                    break;
                }
            }
            match self.ring.submit(false) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
            let mut progress = false;
            while let Some(done) = self.ring.completion()? {
                progress = true;
                match done.operation {
                    Operation::Accept(_listener) => {
                        self.accepting = false;
                        if let Some(socket) = done.accepted {
                            if stop.load(Ordering::Acquire) {
                                drop(socket);
                            } else if self.connections.len() >= c.connections {
                                self.stats.rejected.fetch_add(1, Ordering::Relaxed);
                                drop(socket);
                            } else {
                                let id = self.next;
                                self.next = self.next.checked_add(1).ok_or_else(|| {
                                    io::Error::other("connection token exhausted")
                                })?;
                                socket.set_nonblocking(false)?;
                                let connection = Connection::new(socket, &c)?;
                                self.connections.insert(
                                    id,
                                    Active {
                                        connection,
                                        reading: false,
                                        writing: false,
                                    },
                                );
                                self.stats.accepted.fetch_add(1, Ordering::Relaxed);
                            }
                        } else if !retry(done.result) {
                            return Err(cqe_error(done.result));
                        }
                    }
                    Operation::Recv { buffer, .. } => {
                        let (id, writing) = self
                            .operations
                            .remove(&done.token.value())
                            .ok_or_else(|| io::Error::other("unknown transport recv token"))?;
                        if writing {
                            return Err(io::Error::other("recv token kind mismatch"));
                        }
                        if let Some(active) = self.connections.get_mut(&id) {
                            active.reading = false;
                            let result = if done.result >= 0 {
                                let n = done.result as usize;
                                if n > buffer.len() {
                                    return Err(io::Error::other("recv exceeds owned buffer"));
                                }
                                active.connection.ingest(&buffer[..n], &self.stats)
                            } else if retry(done.result) {
                                Ok(())
                            } else {
                                Err(cqe_error(done.result))
                            };
                            if result.is_err() {
                                self.close(id);
                            }
                        }
                    }
                    Operation::Send { buffer, .. } => {
                        let (id, writing) = self
                            .operations
                            .remove(&done.token.value())
                            .ok_or_else(|| io::Error::other("unknown transport send token"))?;
                        if !writing {
                            return Err(io::Error::other("send token kind mismatch"));
                        }
                        if let Some(active) = self.connections.get_mut(&id) {
                            active.writing = false;
                            let result = if done.result >= 0 {
                                let n = done.result as usize;
                                if n > buffer.len() {
                                    return Err(io::Error::other("send exceeds owned buffer"));
                                }
                                active.connection.finish_send(n, &self.stats)
                            } else if retry(done.result) {
                                Ok(())
                            } else {
                                Err(cqe_error(done.result))
                            };
                            if result.is_err() {
                                self.close(id);
                            }
                        }
                    }
                    Operation::Nop | Operation::Cancel(_) => {
                        return Err(io::Error::other("unexpected transport operation"));
                    }
                }
            }
            if !self.accepting && !stop.load(Ordering::Acquire) {
                match self.ring.queue(Operation::Accept(listener.try_clone()?)) {
                    Ok(_) => {
                        self.accepting = true;
                        progress = true;
                    }
                    Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err((e, _)) => return Err(e),
                }
            }
            let mut closing = Vec::new();
            for (&id, active) in &mut self.connections {
                let conn = &mut active.connection;
                // Buffered complete requests get a turn even without a kernel event.
                if (!stop.load(Ordering::Acquire)
                    && conn.process(&c, &backend, &self.stats).is_err())
                    || conn.done(&c)
                {
                    closing.push(id);
                    continue;
                }
                if !stop.load(Ordering::Acquire)
                    && !active.reading
                    && !conn.eof
                    && conn.room(&c)
                    && conn.input.remaining() > 0
                {
                    let n = c.io_budget.min(IO_CHUNK).min(conn.input.remaining());
                    let op = Operation::Recv {
                        socket: conn.socket.try_clone()?,
                        buffer: vec![0; n].into_boxed_slice(),
                    };
                    match self.ring.queue(op) {
                        Ok(t) => {
                            active.reading = true;
                            self.operations.insert(t.value(), (id, false));
                            progress = true;
                        }
                        Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err((e, _)) => return Err(e),
                    }
                }
                if !active.writing
                    && let Some(buffer) = conn.begin_send(c.io_budget.min(IO_CHUNK))
                {
                    let op = Operation::Send {
                        socket: conn.socket.try_clone()?,
                        buffer,
                    };
                    match self.ring.queue(op) {
                        Ok(t) => {
                            active.writing = true;
                            self.operations.insert(t.value(), (id, true));
                            progress = true;
                        }
                        Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => {}
                        Err((e, _)) => return Err(e),
                    }
                }
            }
            self.stats
                .peak_ring_bytes
                .fetch_max(self.ring.buffer_bytes() as u64, Ordering::Relaxed);
            for id in closing {
                self.close(id);
            }
            if !progress {
                thread::sleep(Duration::from_micros(100));
            }
        }
        Ok(())
    }
}
impl Drop for Driver {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.finish();
        }
    }
}
fn retry(result: i32) -> bool {
    matches!(result, -4 | -11 | -103)
}
fn cqe_error(result: i32) -> io::Error {
    if result < 0 {
        io::Error::from_raw_os_error(result.saturating_neg())
    } else {
        io::Error::other("missing accepted descriptor")
    }
}
pub(super) fn run(
    listener: TcpListener,
    backend: Arc<Mutex<Box<dyn Backend>>>,
    c: Config,
    stop: Arc<AtomicBool>,
    stats: Arc<Counters>,
) -> io::Result<()> {
    // A quarantine is fatal process state: never build replacement rings repeatedly.
    if Ring::quarantined_rings() != 0 {
        return Err(io::Error::other(
            "prior io_uring quarantine requires process restart",
        ));
    }
    let mut driver = Driver {
        ring: Ring::new(256)?,
        connections: BTreeMap::new(),
        operations: BTreeMap::new(),
        stats,
        next: 1,
        accepting: false,
        finished: false,
    };
    let result = driver.run(listener, backend, c, stop);
    let cleanup = driver.finish();
    result.and(cleanup)
}
