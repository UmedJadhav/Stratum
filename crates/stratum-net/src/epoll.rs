//! Narrow synchronous Linux epoll ABI boundary.
use super::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
};
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
compile_error!("epoll ABI audited only on x86_64 and aarch64 Linux");
#[repr(C)]
#[cfg_attr(target_arch = "x86_64", repr(packed))]
#[derive(Clone, Copy, Default)]
struct Event {
    events: u32,
    token: u64,
}
#[cfg(target_arch = "x86_64")]
const _: () = {
    assert!(size_of::<Event>() == 12);
    assert!(align_of::<Event>() == 1);
    assert!(std::mem::offset_of!(Event, token) == 4);
};
#[cfg(target_arch = "aarch64")]
const _: () = {
    assert!(size_of::<Event>() == 16);
    assert!(align_of::<Event>() == 8);
    assert!(std::mem::offset_of!(Event, token) == 8);
};
unsafe extern "C" {
    fn epoll_create1(flags: i32) -> i32;
    fn epoll_ctl(epfd: i32, op: i32, fd: i32, event: *mut Event) -> i32;
    fn epoll_wait(epfd: i32, events: *mut Event, maxevents: i32, timeout: i32) -> i32;
}
const IN: u32 = 1;
const OUT: u32 = 4;
const RDHUP: u32 = 0x2000;
struct Poller(OwnedFd);
impl Poller {
    fn new() -> io::Result<Self> {
        // SAFETY: scalar argument, no borrowed memory. Successful fd is newly owned.
        let fd = unsafe { epoll_create1(0x80000) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: successful create returned a unique open descriptor, transferred once.
        Ok(Self(unsafe { OwnedFd::from_raw_fd(fd) }))
    }
    fn ctl(&self, op: i32, fd: RawFd, token: u64, events: u32) -> io::Result<()> {
        let mut event = Event { events, token };
        loop {
            // SAFETY: both fds remain owned during call; initialized correctly laid out
            // event lives across call; epoll copies it and never retains this pointer.
            if unsafe { epoll_ctl(self.0.as_raw_fd(), op, fd, &mut event) } == 0 {
                return Ok(());
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
    fn wait(&self, events: &mut [Event; 128], timeout: i32) -> io::Result<usize> {
        loop {
            // SAFETY: 128 initialized writable events match count and target ABI. Kernel
            // writes at most count entries; no memory borrowed beyond syscall return.
            let n = unsafe { epoll_wait(self.0.as_raw_fd(), events.as_mut_ptr(), 128, timeout) };
            if n >= 0 {
                return Ok(n as usize);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
}
pub(super) fn run(
    listener: TcpListener,
    backend: Arc<Mutex<Box<dyn Backend>>>,
    c: Config,
    stop: Arc<AtomicBool>,
    stats: Arc<Counters>,
) -> io::Result<()> {
    let poll = Poller::new()?;
    poll.ctl(1, listener.as_raw_fd(), 0, IN)?;
    let mut connections: BTreeMap<u64, Connection> = BTreeMap::new();
    let mut next = 1u64;
    let mut events = [Event::default(); 128];
    let mut pending = BTreeSet::new();
    while !stop.load(Ordering::Acquire) {
        let n = poll.wait(&mut events, if pending.is_empty() { 10 } else { 0 })?;
        let mut ready = std::mem::take(&mut pending);
        for event in &events[..n] {
            let token = event.token;
            if token == 0 {
                // Bound accept work even under an endless connection flood. LT wakes again.
                for _ in 0..c.connections {
                    match listener.accept() {
                        Ok((socket, _)) => {
                            if connections.len() >= c.connections {
                                stats.rejected.fetch_add(1, Ordering::Relaxed);
                                drop(socket);
                                continue;
                            }
                            let token = next;
                            next = next
                                .checked_add(1)
                                .ok_or_else(|| io::Error::other("connection token exhausted"))?;
                            socket.set_nonblocking(true)?;
                            let conn = Connection::new(socket, &c)?;
                            poll.ctl(1, conn.socket.as_raw_fd(), token, IN | RDHUP)?;
                            connections.insert(token, conn);
                            stats.accepted.fetch_add(1, Ordering::Relaxed);
                            ready.insert(token);
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) => return Err(e),
                    }
                }
            } else {
                ready.insert(token);
            }
        }
        let mut close = Vec::new();
        for (&token, conn) in &mut connections {
            if ready.contains(&token) {
                if conn
                    .read(&c, true, &stats)
                    .and_then(|()| conn.process(&c, &backend, &stats))
                    .and_then(|()| conn.write(&c, &stats))
                    .is_err()
                {
                    close.push(token);
                    continue;
                }
                if conn.room(&c) && conn.buffered() {
                    pending.insert(token);
                }
                // Writable interest only with queued bytes; read disabled under backpressure.
                let interest = if !conn.eof && conn.room(&c) {
                    IN | RDHUP
                } else {
                    0
                } | if conn.out.is_empty() { 0 } else { OUT };
                poll.ctl(3, conn.socket.as_raw_fd(), token, interest)?;
            }
            if conn.done(&c) {
                close.push(token);
            }
        }
        for token in close {
            if let Some(conn) = connections.remove(&token) {
                poll.ctl(2, conn.socket.as_raw_fd(), token, 0)?;
                pending.remove(&token);
                stats.closed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    for (token, conn) in connections {
        poll.ctl(2, conn.socket.as_raw_fd(), token, 0)?;
        stats.closed.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}
