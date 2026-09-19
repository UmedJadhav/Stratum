use crate::{Token, tokens::Slots};
#[path = "abi.rs"]
mod abi;
use abi::*;
use std::{
    ffi::{c_int, c_long, c_void},
    io,
    mem::ManuallyDrop,
    net::{TcpListener, TcpStream},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr::NonNull,
    sync::atomic::{AtomicU32, AtomicUsize, Ordering},
};
unsafe extern "C" {
    fn syscall(number: c_long, ...) -> c_long;
    fn mmap(
        addr: *mut c_void,
        len: usize,
        prot: c_int,
        flags: c_int,
        fd: c_int,
        offset: i64,
    ) -> *mut c_void;
    fn munmap(addr: *mut c_void, len: usize) -> c_int;
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn full() -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, "ring or operation slots full")
}
struct Map {
    base: NonNull<u8>,
    len: usize,
}
impl Map {
    fn new(fd: &OwnedFd, len: usize, offset: i64) -> io::Result<Self> {
        if len == 0 || len > isize::MAX as usize {
            return Err(invalid("mapping length out of range"));
        }
        // SAFETY: kernel selects address; fd live; checked nonzero length; Linux MAP_SHARED/PROT_READ|WRITE.
        let p = unsafe { mmap(std::ptr::null_mut(), len, 3, 1, fd.as_raw_fd(), offset) };
        if p as isize == -1 {
            return Err(io::Error::last_os_error());
        }
        let Some(base) = NonNull::new(p.cast()) else {
            // SAFETY: mmap succeeded at address zero; unmap immediately, never dereference it.
            unsafe { munmap(p, len) };
            return Err(invalid("null mapping unsupported"));
        };
        Ok(Self { base, len })
    }
    fn check<T>(&self, offset: u32, count: usize) -> io::Result<()> {
        let start = offset as usize;
        let end = count
            .checked_mul(size_of::<T>())
            .and_then(|n| start.checked_add(n))
            .ok_or_else(|| invalid("offset overflow"))?;
        if end > self.len || !(self.base.as_ptr() as usize + start).is_multiple_of(align_of::<T>())
        {
            return Err(invalid("unaligned or out-of-range ring offset"));
        }
        Ok(())
    }
    fn atomic(&self, offset: u32) -> &AtomicU32 {
        // SAFETY: constructor validated range/alignment; mapped indices are shared atomic u32s;
        // mapping outlives reference; there are no non-atomic accesses to these indices.
        unsafe { &*self.base.as_ptr().add(offset as usize).cast::<AtomicU32>() }
    }
    fn read<T: Copy>(&self, offset: u32, index: usize) -> T {
        // SAFETY: constructor validates the complete array. Caller observes publication before read.
        unsafe {
            self.base
                .as_ptr()
                .add(offset as usize)
                .cast::<T>()
                .add(index)
                .read_volatile()
        }
    }
    fn write<T>(&self, offset: u32, index: usize, value: T) {
        // SAFETY: constructor validates the complete array. Caller has unique producer ownership.
        unsafe {
            self.base
                .as_ptr()
                .add(offset as usize)
                .cast::<T>()
                .add(index)
                .write_volatile(value);
        }
    }
}
impl Drop for Map {
    fn drop(&mut self) {
        // SAFETY: uniquely owned successful mmap; no references survive owner destruction.
        unsafe {
            munmap(self.base.as_ptr().cast(), self.len);
        }
    }
}
/// Result ownership is returned only after a terminal CQE.
#[derive(Debug)]
pub enum Operation {
    Nop,
    Accept(TcpListener),
    Recv {
        socket: TcpStream,
        buffer: Box<[u8]>,
    },
    Send {
        socket: TcpStream,
        buffer: Box<[u8]>,
    },
    Cancel(Token),
}
#[derive(Debug)]
pub struct Completion {
    pub token: Token,
    pub result: i32,
    pub operation: Operation,
    pub accepted: Option<TcpStream>,
}
static QUARANTINED: AtomicUsize = AtomicUsize::new(0);

struct Inner {
    fd: OwnedFd,
    sq: Map,
    cq: Option<Map>,
    sqes: Map,
    params: Params,
    slots: Slots<Operation>,
    poisoned: bool,
    buffer_bytes: usize,
}
/// Single-owner ring. Pending operations on Drop quarantine all resources; drain first.
/// No pointers, raw SQEs or borrowed kernel buffers are exposed.
pub struct Ring {
    inner: ManuallyDrop<Inner>,
}
impl Ring {
    /// Setup and map a bounded ring. Errors include kernel policy denial/unsupported.
    pub fn new(entries: u32) -> io::Result<Self> {
        Self::construct(entries, None, false)
    }
    fn construct(entries: u32, fail_map: Option<usize>, separate: bool) -> io::Result<Self> {
        if entries == 0 || entries > 256 || !entries.is_power_of_two() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "entries must be power of two in 1..=256",
            ));
        }
        let mut p = Params::default();
        // SAFETY: params is initialized correctly sized writable UAPI memory; no setup flags.
        let raw = unsafe { syscall(SETUP as c_long, entries, &mut p as *mut Params) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let raw = i32::try_from(raw).map_err(|_| invalid("kernel descriptor does not fit int"))?;
        // SAFETY: successful setup returned a new uniquely owned descriptor.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        if p.flags != 0
            || !p.sq_entries.is_power_of_two()
            || p.sq_entries > 256
            || !p.cq_entries.is_power_of_two()
            || p.cq_entries > 512
        {
            return Err(invalid("unsupported returned ring geometry"));
        }
        let sq_len = extent(p.sq_off.array, p.sq_entries, size_of::<u32>())?;
        let cq_len = extent(p.cq_off.cqes, p.cq_entries, size_of::<Cqe>())?;
        if sq_len > 65536 || cq_len > 65536 {
            return Err(invalid("ring mapping exceeds supported bound"));
        }
        let single = p.features & SINGLE_MMAP != 0 && !separate;
        let mut maps = 0;
        let mut map = |len, off| {
            maps += 1;
            if fail_map == Some(maps) {
                Err(io::Error::other("injected mmap failure"))
            } else {
                Map::new(&fd, len, off)
            }
        };
        let sq = map(if single { sq_len.max(cq_len) } else { sq_len }, SQ_RING)?;
        let cq = if single {
            None
        } else {
            Some(map(cq_len, CQ_RING)?)
        };
        let sqes = map(extent(0, p.sq_entries, size_of::<Sqe>())?, SQES)?;
        let cm = cq.as_ref().unwrap_or(&sq);
        for off in [
            p.sq_off.head,
            p.sq_off.tail,
            p.sq_off.ring_mask,
            p.sq_off.ring_entries,
            p.sq_off.flags,
            p.sq_off.dropped,
        ] {
            sq.check::<AtomicU32>(off, 1)?;
        }
        for off in [
            p.cq_off.head,
            p.cq_off.tail,
            p.cq_off.ring_mask,
            p.cq_off.ring_entries,
            p.cq_off.overflow,
        ] {
            cm.check::<AtomicU32>(off, 1)?;
        }
        sq.check::<u32>(p.sq_off.array, p.sq_entries as usize)?;
        cm.check::<Cqe>(p.cq_off.cqes, p.cq_entries as usize)?;
        sqes.check::<Sqe>(0, p.sq_entries as usize)?;
        if sq.atomic(p.sq_off.ring_mask).load(Ordering::Relaxed) != p.sq_entries - 1
            || cm.atomic(p.cq_off.ring_mask).load(Ordering::Relaxed) != p.cq_entries - 1
            || sq.atomic(p.sq_off.ring_entries).load(Ordering::Relaxed) != p.sq_entries
            || cm.atomic(p.cq_off.ring_entries).load(Ordering::Relaxed) != p.cq_entries
        {
            return Err(invalid("ring geometry mismatch"));
        }
        Ok(Self {
            inner: ManuallyDrop::new(Inner {
                fd,
                sq,
                cq,
                sqes,
                params: p,
                slots: Slots::new(256),
                buffer_bytes: 0,
                poisoned: false,
            }),
        })
    }
    pub fn pending(&self) -> usize {
        self.inner.slots.live()
    }
    pub fn single_mapping(&self) -> bool {
        self.inner.cq.is_none()
    }
    pub fn capacity(&self) -> u32 {
        self.inner.params.sq_entries
    }
    /// Process-global count of last-resort quarantines; a service must fail closed on increase.
    pub fn quarantined_rings() -> usize {
        QUARANTINED.load(Ordering::Relaxed)
    }
    pub fn is_poisoned(&self) -> bool {
        self.inner.poisoned
    }
    pub fn buffer_bytes(&self) -> usize {
        self.inner.buffer_bytes
    }
    /// Stop externally queuing work, cancel original operations, and consume all terminal CQEs.
    /// Timeout/error retains ownership in this Ring; retry or quarantine, never reuse buffers.
    pub fn shutdown(&mut self, timeout: std::time::Duration) -> io::Result<()> {
        let start = std::time::Instant::now();
        let mut targets: std::collections::VecDeque<_> = self
            .inner
            .slots
            .tokens()
            .into_iter()
            .filter(|t| !matches!(self.inner.slots.get(*t), Some(Operation::Cancel(_))))
            .collect();
        while self.pending() != 0 {
            if start.elapsed() >= timeout {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "terminal drain timed out; owners retained",
                ));
            }
            while let Some(target) = targets.front().copied() {
                if !self.inner.slots.contains(target) {
                    targets.pop_front();
                    continue;
                }
                match self.queue(Operation::Cancel(target)) {
                    Ok(_) => {
                        targets.pop_front();
                    }
                    Err((e, _)) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err((e, _)) => return Err(e),
                }
            }
            match self.submit(false) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
            while self.completion()?.is_some() {}
            if self.pending() != 0 {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        Ok(())
    }
    /// Queues an owned operation. Rejection returns its owner; no publication occurred.
    pub fn queue(&mut self, mut operation: Operation) -> Result<Token, (io::Error, Operation)> {
        if let Err(e) = self.health() {
            return Err((e, operation));
        }
        let i = &mut *self.inner;
        let p = &i.params;
        let head = i.sq.atomic(p.sq_off.head).load(Ordering::Acquire);
        let tail = i.sq.atomic(p.sq_off.tail).load(Ordering::Relaxed);
        if tail.wrapping_sub(head) >= p.sq_entries {
            return Err((full(), operation));
        }
        let charge = match &operation {
            Operation::Recv { buffer, .. } | Operation::Send { buffer, .. } => buffer.len(),
            _ => 0,
        };
        if i.buffer_bytes + charge > 32 * 1024 * 1024
            || (!matches!(operation, Operation::Cancel(_)) && i.slots.live() >= 128)
        {
            return Err((full(), operation));
        }
        let mut sqe = Sqe {
            fd: -1,
            ..Sqe::default()
        };
        match &mut operation {
            Operation::Nop => sqe.opcode = NOP,
            Operation::Accept(s) => {
                sqe.opcode = ACCEPT;
                sqe.fd = s.as_raw_fd();
                sqe.op_flags = CLOEXEC;
            }
            Operation::Recv { socket, buffer } | Operation::Send { socket, buffer } => {
                if buffer.is_empty() || buffer.len() > 1024 * 1024 {
                    return Err((
                        io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "buffer length must be 1..=1MiB",
                        ),
                        operation,
                    ));
                }
                sqe.fd = socket.as_raw_fd();
                sqe.addr = buffer.as_mut_ptr() as u64;
                sqe.len = buffer.len() as u32;
            }
            Operation::Cancel(target) => {
                if !i.slots.contains(*target) {
                    return Err((invalid("cancel target not live"), operation));
                }
                sqe.opcode = CANCEL;
                sqe.addr = target.0;
            }
        }
        match &operation {
            Operation::Recv { .. } => sqe.opcode = RECV,
            Operation::Send { .. } => {
                sqe.opcode = SEND;
                sqe.op_flags = NOSIGNAL;
            }
            _ => {}
        }
        let token = match i.slots.insert(operation) {
            Ok(t) => t,
            Err(op) => return Err((full(), op)),
        };
        i.buffer_bytes += charge;
        sqe.user_data = token.0;
        let index = (tail & (p.sq_entries - 1)) as usize;
        i.sqes.write(0, index, sqe);
        i.sq.write(p.sq_off.array, index, index as u32);
        i.sq.atomic(p.sq_off.tail)
            .store(tail.wrapping_add(1), Ordering::Release);
        Ok(token)
    }
    pub fn nop(&mut self) -> io::Result<Token> {
        self.queue(Operation::Nop).map_err(|(e, _)| e)
    }
    /// Submit the currently queued prefix. Partial counts and EINTR retain owners.
    /// wait=true may block until one completion; use only if outstanding work can finish.
    pub fn submit(&mut self, wait: bool) -> io::Result<usize> {
        self.health()?;
        let i = &self.inner;
        let p = &i.params;
        let head = i.sq.atomic(p.sq_off.head).load(Ordering::Acquire);
        let tail = i.sq.atomic(p.sq_off.tail).load(Ordering::Relaxed);
        let count = tail.wrapping_sub(head);
        let wait = wait && self.pending() != 0;
        // SAFETY: live ring fd and bounded queue length; no sigmask pointer, no extended args.
        let n = unsafe {
            syscall(
                ENTER as c_long,
                i.fd.as_raw_fd(),
                count,
                u32::from(wait),
                if wait { GETEVENTS } else { 0u32 },
                std::ptr::null::<c_void>(),
                0usize,
            )
        };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(n as usize)
    }
    fn health(&mut self) -> io::Result<()> {
        let i = &mut *self.inner;
        let cm = i.cq.as_ref().unwrap_or(&i.sq);
        if i.sq.atomic(i.params.sq_off.flags).load(Ordering::Acquire) & SQ_CQ_OVERFLOW != 0
            || i.sq.atomic(i.params.sq_off.dropped).load(Ordering::Acquire) != 0
            || cm.atomic(i.params.cq_off.overflow).load(Ordering::Acquire) != 0
        {
            i.poisoned = true;
        }
        if i.poisoned {
            Err(invalid(
                "ring poisoned: overflow, dropped SQE or unknown completion",
            ))
        } else {
            Ok(())
        }
    }
    /// Copy and release one CQE, returning the exclusively owned completed buffer.
    pub fn completion(&mut self) -> io::Result<Option<Completion>> {
        self.health()?;
        let i = &mut *self.inner;
        let p = &i.params;
        let cm = i.cq.as_ref().unwrap_or(&i.sq);
        let head = cm.atomic(p.cq_off.head).load(Ordering::Relaxed);
        let tail = cm.atomic(p.cq_off.tail).load(Ordering::Acquire);
        if head == tail {
            return Ok(None);
        }
        if tail.wrapping_sub(head) > p.cq_entries {
            i.poisoned = true;
            return Err(invalid("CQ distance exceeds capacity"));
        }
        let c: Cqe = cm.read(p.cq_off.cqes, (head & (p.cq_entries - 1)) as usize);
        // Adopt a known accept result before any subsequent validation error.
        let accepted = if matches!(i.slots.get(Token(c.user_data)), Some(Operation::Accept(_)))
            && c.res >= 0
        {
            // SAFETY: a known single-shot accept transfers one new descriptor in its CQE.
            Some(unsafe { TcpStream::from_raw_fd(c.res) })
        } else {
            None
        };
        let hints = if matches!(
            i.slots.get(Token(c.user_data)),
            Some(Operation::Accept(_) | Operation::Recv { .. })
        ) {
            SOCK_NONEMPTY
        } else {
            0
        };
        if c.flags & !hints != 0 || !i.slots.contains(Token(c.user_data)) {
            i.poisoned = true;
            // Consume once: even a quarantined ring must never adopt this descriptor twice.
            cm.atomic(p.cq_off.head)
                .store(head.wrapping_add(1), Ordering::Release);
            return Err(invalid("nonterminal flags or unknown completion"));
        }
        let operation = i.slots.remove(Token(c.user_data))?;
        i.buffer_bytes -= match &operation {
            Operation::Recv { buffer, .. } | Operation::Send { buffer, .. } => buffer.len(),
            _ => 0,
        };
        cm.atomic(p.cq_off.head)
            .store(head.wrapping_add(1), Ordering::Release);
        Ok(Some(Completion {
            token: Token(c.user_data),
            result: c.res,
            operation,
            accepted,
        }))
    }
}
fn extent(offset: u32, count: u32, width: usize) -> io::Result<usize> {
    (count as usize)
        .checked_mul(width)
        .and_then(|n| (offset as usize).checked_add(n))
        .filter(|n| *n <= isize::MAX as usize)
        .ok_or_else(|| invalid("ring extent overflow"))
}
impl Drop for Ring {
    fn drop(&mut self) {
        if self.pending() == 0 {
            // SAFETY: no outstanding SQEs: kernel cannot reference any operation owner. Inner dropped once.
            unsafe { ManuallyDrop::drop(&mut self.inner) };
        } else {
            QUARANTINED.fetch_add(1, Ordering::Relaxed);
        }
        // Otherwise leave Inner quarantined. Never infer terminal ownership from ring close.
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn abi_sizes() {
        assert_eq!(size_of::<Sqe>(), 64);
        assert_eq!(size_of::<Params>(), 120);
    }
    #[test]
    fn invalid_setup() {
        assert!(Ring::new(0).is_err());
        assert!(Ring::new(3).is_err());
        assert!(Ring::new(512).is_err());
    }
    #[test]
    #[ignore = "requires actual io_uring policy permission; explicit native gate"]
    fn native_tiny_ring_wrap_full_and_cleanup() {
        for _ in 0..32 {
            let mut ring = Ring::new(2).unwrap();
            for _ in 0..64 {
                let a = ring.nop().unwrap();
                let b = ring.nop().unwrap();
                assert_ne!(a, b);
                assert_eq!(ring.nop().unwrap_err().kind(), io::ErrorKind::WouldBlock);
                let mut seen = Vec::new();
                while ring.pending() > 0 {
                    match ring.submit(true) {
                        Ok(_) => {}
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => panic!("{e}"),
                    }
                    while let Some(c) = ring.completion().unwrap() {
                        assert_eq!(c.result, 0);
                        seen.push(c.token);
                    }
                }
                assert_eq!(seen.len(), 2);
                assert!(seen.contains(&a) && seen.contains(&b));
            }
        }
    }
    #[test]
    #[ignore = "requires native Linux ring setup"]
    fn native_partial_constructor_cleanup() {
        fn fds() -> usize {
            std::fs::read_dir("/proc/self/fd").unwrap().count()
        }
        let before = fds();
        for _ in 0..64 {
            for stage in 1..=2 {
                assert!(Ring::construct(2, Some(stage), false).is_err());
            }
        }
        assert_eq!(fds(), before);
    }

    #[test]
    #[ignore = "requires native Linux sockets and ring operations"]
    fn native_out_of_order_recv_nop_and_cancel_terminal() {
        use std::io::Write;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        let mut ring = Ring::new(2).unwrap();
        let recv = ring
            .queue(Operation::Recv {
                socket: server,
                buffer: vec![0; 8].into_boxed_slice(),
            })
            .unwrap();
        let nop = ring.nop().unwrap();
        ring.submit(true).unwrap();
        let c = ring.completion().unwrap().unwrap();
        assert_eq!(
            c.token, nop,
            "blocked recv must not prevent independent NOP"
        );
        assert_eq!(ring.pending(), 1);
        assert_eq!(ring.buffer_bytes(), 8);
        client.write_all(b"hello").unwrap();
        loop {
            ring.submit(true).unwrap();
            if let Some(c) = ring.completion().unwrap() {
                assert_eq!(c.token, recv);
                assert_eq!(c.result, 5);
                break;
            }
        }
        assert_eq!(ring.buffer_bytes(), 0);
        let (server, peer) = {
            let c = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let s = listener.accept().unwrap();
            (s.0, c)
        };
        ring.queue(Operation::Recv {
            socket: server,
            buffer: vec![0; 8].into_boxed_slice(),
        })
        .unwrap();
        ring.submit(false).unwrap();
        assert_eq!(ring.pending(), 1);
        assert!(
            ring.completion().unwrap().is_none(),
            "recv must remain blocked while peer is live"
        );
        ring.shutdown(std::time::Duration::from_secs(3)).unwrap();
        assert_eq!(ring.pending(), 0);
        drop(peer);
    }
    #[test]
    #[ignore = "requires native Linux setup; serialized fd and mapping inventory"]
    fn native_cancel_repeated_no_fd_or_mapping_leak() {
        fn inventory() -> (usize, usize) {
            (
                std::fs::read_dir("/proc/self/fd").unwrap().count(),
                std::fs::read_to_string("/proc/self/maps")
                    .unwrap()
                    .lines()
                    .filter(|s| s.contains("io_uring"))
                    .count(),
            )
        }
        let before = inventory();
        let q = Ring::quarantined_rings();
        for _ in 0..64 {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let mut ring = Ring::new(2).unwrap();
            ring.queue(Operation::Accept(listener)).unwrap();
            ring.submit(false).unwrap();
            ring.shutdown(std::time::Duration::from_secs(3)).unwrap();
        }
        assert_eq!(inventory(), before);
        assert_eq!(Ring::quarantined_rings(), q);
    }
    #[test]
    fn checked_extent_and_mapping_ranges() {
        // An aligned allocated region permits range checking without dereferencing a fake mmap.
        let mut words = [0u64; 8];
        let map = ManuallyDrop::new(Map {
            base: NonNull::new(words.as_mut_ptr().cast()).unwrap(),
            len: 64,
        });
        assert!(map.check::<AtomicU32>(0, 1).is_ok());
        assert!(map.check::<AtomicU32>(1, 1).is_err());
        assert!(map.check::<Cqe>(56, 1).is_err());
        assert!(map.check::<Sqe>(0, usize::MAX).is_err());
        assert!(map.check::<Sqe>(0, 1).is_ok());
        assert_eq!(extent(16, 2, 16).unwrap(), 48);
    }

    #[test]
    #[ignore = "requires native Linux ring setup/mappings"]
    fn native_separate_mapping_and_all_failure_stages() {
        fn inventory() -> (usize, usize) {
            (
                std::fs::read_dir("/proc/self/fd").unwrap().count(),
                std::fs::read_to_string("/proc/self/maps")
                    .unwrap()
                    .lines()
                    .filter(|s| s.contains("io_uring"))
                    .count(),
            )
        }
        let before = inventory();
        for _ in 0..32 {
            for stage in 1..=3 {
                assert!(Ring::construct(2, Some(stage), true).is_err());
            }
            let mut ring = Ring::construct(2, None, true).unwrap();
            assert!(!ring.single_mapping());
            assert!(Map::new(&ring.inner.fd, 4096, 0x40000000).is_err());
            ring.nop().unwrap();
            ring.submit(true).unwrap();
            assert_eq!(ring.completion().unwrap().unwrap().result, 0);
            assert_eq!(ring.pending(), 0);
        }
        assert_eq!(inventory(), before);
    }
    #[test]
    #[ignore = "requires native Linux setup and cancellation"]
    fn native_timeout_retains_owner_and_overflow_fails_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut ring = Ring::new(2).unwrap();
        ring.queue(Operation::Accept(listener)).unwrap();
        assert_eq!(
            ring.shutdown(std::time::Duration::ZERO).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(ring.pending(), 1);
        ring.shutdown(std::time::Duration::from_secs(3)).unwrap();
        let cq = ring.inner.cq.as_ref().unwrap_or(&ring.inner.sq);
        // Idle ring: no kernel producer is changing the overflow word during injection.
        cq.atomic(ring.inner.params.cq_off.overflow)
            .store(1, Ordering::Release);
        assert!(ring.nop().is_err());
        assert!(ring.is_poisoned());
        assert_eq!(ring.pending(), 0);
        let mut backlog = Ring::new(2).unwrap();
        // NODROP kernels can backlog CQEs without incrementing the dropped counter.
        // Idle-ring atomic injection exercises this independent health signal.
        backlog
            .inner
            .sq
            .atomic(backlog.inner.params.sq_off.flags)
            .store(SQ_CQ_OVERFLOW, Ordering::Release);
        assert_eq!(
            backlog
                .inner
                .cq
                .as_ref()
                .unwrap_or(&backlog.inner.sq)
                .atomic(backlog.inner.params.cq_off.overflow)
                .load(Ordering::Acquire),
            0
        );
        assert!(backlog.nop().is_err());
        assert!(backlog.is_poisoned());
        assert_eq!(backlog.pending(), 0);
    }

    #[test]
    #[ignore = "requires native Linux io_uring submission"]
    fn native_partial_enter_keeps_both_owners_until_cqes() {
        let mut ring = Ring::new(2).unwrap();
        let a = ring.nop().unwrap();
        let b = ring.nop().unwrap();
        // Ask the real kernel to consume only the first queued SQE, deterministically
        // reproducing the partial-prefix state a short enter return leaves behind.
        // SAFETY: same live fd/scalar/no-sigmask contract as Ring::submit; count is 1.
        let n = unsafe {
            syscall(
                ENTER as c_long,
                ring.inner.fd.as_raw_fd(),
                1u32,
                0u32,
                0u32,
                std::ptr::null::<c_void>(),
                0usize,
            )
        };
        assert_eq!(n, 1);
        assert_eq!(
            ring.pending(),
            2,
            "submission must not release either operation"
        );
        let p = &ring.inner.params;
        assert_eq!(
            ring.inner
                .sq
                .atomic(p.sq_off.tail)
                .load(Ordering::Relaxed)
                .wrapping_sub(ring.inner.sq.atomic(p.sq_off.head).load(Ordering::Acquire)),
            1
        );
        let mut seen = Vec::new();
        while ring.pending() != 0 {
            ring.submit(true).unwrap();
            while let Some(c) = ring.completion().unwrap() {
                assert_eq!(c.result, 0);
                seen.push(c.token);
            }
        }
        assert_eq!(seen.len(), 2);
        assert!(seen.contains(&a) && seen.contains(&b));
    }

    #[test]
    #[ignore = "requires Linux syscall ABI; no policy changes"]
    fn native_libc_setup_error_uses_errno_not_negative_errno() {
        let mut p = Params::default();
        // SAFETY: valid initialized parameter block; zero entries intentionally rejected by kernel.
        let raw = unsafe { syscall(SETUP as c_long, 0u32, &mut p as *mut Params) };
        let error = io::Error::last_os_error();
        assert_eq!(raw, -1, "libc wrapper must normalize syscall error to -1");
        // EINVAL is expected on permitted hosts; a policy denial is a real distinct result.
        assert_eq!(
            error.raw_os_error(),
            Some(22),
            "native gate requires actual allowed io_uring setup policy"
        );
    }
}

#[path = "multishot.rs"]
mod multishot;
pub use multishot::{MultiCompletion, MultiKind, MultiOperation, MultishotRing};
