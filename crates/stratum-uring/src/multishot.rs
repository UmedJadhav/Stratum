//! Separate multishot owner; single-shot Ring remains unchanged.
use super::*;
use crate::buffers::{BufferLedger, MORE};
use std::sync::atomic::AtomicU16;
#[derive(Debug)]
pub enum MultiOperation {
    Nop,
    Accept(TcpListener),
    Recv(TcpStream),
    /// Independent ordinary receive for private wakeup; never selects pool buffers.
    WakeRecv { socket: TcpStream, buffer: Box<[u8]> },
    Send {
        socket: TcpStream,
        buffer: Box<[u8]>,
    },
    Cancel(Token),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiKind {
    Nop,
    Accept,
    Recv,
    WakeRecv,
    Send,
    Cancel,
}
#[derive(Debug)]
pub struct MultiCompletion {
    pub token: Token,
    pub result: i32,
    pub more: bool,
    pub kind: MultiKind,
    pub data: Box<[u8]>,
    pub buffer_id: Option<u16>,
    pub accepted: Option<TcpStream>,
}
struct MultiInner {
    fd: OwnedFd,
    sq: Map,
    cq: Option<Map>,
    sqes: Map,
    params: Params,
    slots: Slots<MultiOperation>,
    pool: Option<Pool>,
    closed: bool,
    enters: u64,
    #[cfg(test)]
    fail_unregister: bool,
    poisoned: bool,
    buffer_bytes: usize,
}
/// Single-owner ring. Pending operations on Drop quarantine all resources; drain first.
/// No pointers, raw SQEs or borrowed kernel buffers are exposed.
pub struct MultishotRing {
    inner: ManuallyDrop<MultiInner>,
}
impl MultishotRing {
    /// Setup and map a bounded ring. Errors include kernel policy denial/unsupported.
    pub fn new(entries: u32, buffers: u16, bytes: usize) -> io::Result<Self> {
        Self::new_with_progress(entries, buffers, bytes, |_| {})
    }
    /// Diagnostic hook names the operation about to be attempted, preserving raw errno.
    pub fn new_with_progress(
        entries: u32,
        buffers: u16,
        bytes: usize,
        mut stage: impl FnMut(&'static str),
    ) -> io::Result<Self> {
        stage("pool-allocation");
        let pool = Pool::new(buffers, bytes)?;
        stage("setup-and-mappings");
        let mut ring = Self::construct(entries, None, false)?;
        ring.inner.pool = Some(pool);
        stage("provided-ring-registration");
        ring.register()?;
        stage("descriptor-publication");
        for id in 0..buffers {
            ring.inner
                .pool
                .as_mut()
                .expect("installed pool")
                .publish(id)?;
        }
        Ok(ring)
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
            inner: ManuallyDrop::new(MultiInner {
                fd,
                sq,
                cq,
                sqes,
                params: p,
                slots: Slots::new(256),
                buffer_bytes: 0,
                pool: None,
                closed: false,
                enters: 0,
                #[cfg(test)]
                fail_unregister: false,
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
            + self
                .inner
                .pool
                .as_ref()
                .map_or(0, |p| p.bytes * p.buffers.len())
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
            .filter(|t| !matches!(self.inner.slots.get(*t), Some(MultiOperation::Cancel(_))))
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
                match self.queue(MultiOperation::Cancel(target)) {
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
        self.unregister()?;
        self.inner.closed = true;
        Ok(())
    }
    /// Queues an owned operation. Rejection returns its owner; no publication occurred.
    pub fn queue(
        &mut self,
        mut operation: MultiOperation,
    ) -> Result<Token, (io::Error, MultiOperation)> {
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
            MultiOperation::Send { buffer, .. } | MultiOperation::WakeRecv {buffer,..} => buffer.len(),
            _ => 0,
        };
        if i.buffer_bytes + charge > 32 * 1024 * 1024
            || (!matches!(operation, MultiOperation::Cancel(_)) && i.slots.live() >= 128)
        {
            return Err((full(), operation));
        }
        let mut sqe = Sqe {
            fd: -1,
            ..Sqe::default()
        };
        match &mut operation {
            MultiOperation::Nop => sqe.opcode = NOP,
            MultiOperation::Accept(s) => {
                sqe.opcode = ACCEPT;
                sqe.fd = s.as_raw_fd();
                sqe.op_flags = CLOEXEC;
            }
            MultiOperation::Send { socket, buffer } => {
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
            MultiOperation::WakeRecv {socket,buffer} => {
                if buffer.is_empty() || buffer.len()>64 {
                    return Err((invalid("wake buffer must be 1..64 bytes"),operation));
                }
                // Stable initialized Box + cloned socket remain in slots until
                // validated terminal CQE. No BUFFER_SELECT, MORE or pool group.
                sqe.opcode=RECV;
                sqe.fd=socket.as_raw_fd();
                sqe.addr=buffer.as_mut_ptr() as u64;
                sqe.len=buffer.len() as u32;
            }
            MultiOperation::Recv(socket) => {
                if i.pool
                    .as_ref()
                    .is_none_or(|pool| !pool.registered || pool.ledger.available() == 0)
                {
                    return Err((full(), operation));
                }
                sqe.opcode = RECV;
                sqe.fd = socket.as_raw_fd();
                sqe.flags = 1 << 5;
                sqe.ioprio = 1 << 1;
                sqe.buf_index = 1;
            }
            MultiOperation::Cancel(target) => {
                if !i.slots.contains(*target) {
                    return Err((invalid("cancel target not live"), operation));
                }
                sqe.opcode = CANCEL;
                sqe.addr = target.0;
            }
        }
        if let MultiOperation::Send { .. } = &operation {
            sqe.opcode = SEND;
            sqe.op_flags = NOSIGNAL;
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
        self.queue(MultiOperation::Nop).map_err(|(e, _)| e)
    }
    /// Submit the currently queued prefix. Partial counts and EINTR retain owners.
    /// wait=true may block until one completion; use only if outstanding work can finish.
    pub fn submit(&mut self, wait: bool) -> io::Result<usize> {
        self.health()?;
        self.inner.enters = self.inner.enters.saturating_add(1);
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
        if i.closed {
            return Err(invalid("multishot ring is shut down"));
        }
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
    pub fn enter_calls(&self) -> u64 {
        self.inner.enters
    }
    pub fn available_buffers(&self) -> usize {
        self.inner.pool.as_ref().map_or(0, |p| p.ledger.available())
    }
    fn register(&mut self) -> io::Result<()> {
        let fd = self.inner.fd.as_raw_fd();
        let pool = self.inner.pool.as_mut().expect("installed pool");
        let reg = BufReg {
            addr: pool.map.base.as_ptr() as u64,
            entries: pool.buffers.len() as u32,
            group: 1,
            ..BufReg::default()
        };
        // SAFETY: initialized ABI struct; live fd; stable page-aligned pool descriptor allocation.
        let n = unsafe { syscall(427 as c_long, fd, 22u32, &reg as *const BufReg, 1u32) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        pool.registered = true; // No fallible work between successful registration and tracking.
        Ok(())
    }
    fn unregister(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if self.inner.fail_unregister {
            return Err(io::Error::from_raw_os_error(5));
        }
        if self.pending() != 0 {
            return Err(invalid("unregister before terminal drain"));
        }
        let fd = self.inner.fd.as_raw_fd();
        let Some(pool) = self.inner.pool.as_mut() else {
            return Ok(());
        };
        if !pool.registered {
            return Ok(());
        }
        let reg = BufReg {
            group: 1,
            ..BufReg::default()
        };
        // SAFETY: all originals and cancels drained; initialized group-only unregister ABI.
        let n = unsafe { syscall(427 as c_long, fd, 23u32, &reg as *const BufReg, 1u32) };
        if n < 0 {
            return Err(io::Error::last_os_error());
        }
        pool.registered = false;
        pool.ledger.unregistered();
        Ok(())
    }
    /// Return an application-owned buffer after all copied bytes have been consumed.
    /// No borrowed slice into the pool escapes; CQ data is an independent allocation.
    pub fn recycle(&mut self, id: u16) -> io::Result<()> {
        self.health()?;
        self.inner
            .pool
            .as_mut()
            .ok_or_else(|| invalid("no pool"))?
            .publish(id)
    }
    pub fn completion(&mut self) -> io::Result<Option<MultiCompletion>> {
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
        let token = Token(c.user_data);
        let kind = match i.slots.get(token) {
            Some(MultiOperation::Nop) => MultiKind::Nop,
            Some(MultiOperation::Accept(_)) => MultiKind::Accept,
            Some(MultiOperation::Recv(_)) => MultiKind::Recv,
            Some(MultiOperation::WakeRecv {..}) => MultiKind::WakeRecv,
            Some(MultiOperation::Send { .. }) => MultiKind::Send,
            Some(MultiOperation::Cancel(_)) => MultiKind::Cancel,
            None => {
                i.poisoned = true;
                return Err(invalid("unknown multishot token"));
            }
        };
        let accepted = if kind == MultiKind::Accept && c.res >= 0 {
            // SAFETY: known single-shot accept CQE transfers unique descriptor ownership.
            Some(unsafe { TcpStream::from_raw_fd(c.res) })
        } else {
            None
        };
        // Consume exactly once, including a known accept whose flags later fail validation.
        cm.atomic(p.cq_off.head)
            .store(head.wrapping_add(1), Ordering::Release);
        let mut data = Box::default();
        let mut buffer_id = None;
        if kind == MultiKind::Recv {
            let pool = i.pool.as_mut().expect("recv requires pool");
            let selected = match pool.ledger.selected(c.res, c.flags) {
                Ok(s) => s,
                Err(e) => {
                    i.poisoned = true;
                    return Err(e);
                }
            };
            buffer_id = selected.id;
            if let Some(id) = selected.id {
                // CQ Acquire + validated whole-buffer ownership makes these bytes exclusive.
                data = pool.buffers[usize::from(id)][..selected.bytes]
                    .to_vec()
                    .into_boxed_slice();
            }
        } else {
            let allowed = if matches!(kind, MultiKind::Accept | MultiKind::WakeRecv) {
                SOCK_NONEMPTY
            } else {
                0
            };
            let oversized = matches!(i.slots.get(token), Some(MultiOperation::Send { buffer, .. } | MultiOperation::WakeRecv { buffer,.. }) if c.res > buffer.len() as i32);
            if c.flags & !allowed != 0 || oversized {
                i.poisoned = true;
                return Err(invalid("unexpected single-shot CQE in multishot owner"));
            }
        }
        let more = c.flags & MORE != 0;
        if !more {
            let owner = i.slots.remove(token)?;
            match owner {
                MultiOperation::Send {buffer,..}=>i.buffer_bytes-=buffer.len(),
                MultiOperation::WakeRecv {buffer,..}=>{
                    i.buffer_bytes-=buffer.len();
                    // Validated terminal ordinary recv owns these initialized bytes.
                    if c.res>0 {data=buffer[..c.res as usize].into();}
                }
                _=>{}
            }
        }
        Ok(Some(MultiCompletion {
            token,
            result: c.res,
            more,
            kind,
            data,
            buffer_id,
            accepted,
        }))
    }
}
impl Drop for MultishotRing {
    fn drop(&mut self) {
        if !self.inner.poisoned && self.pending() == 0 && self.unregister().is_ok() {
            // SAFETY: terminal drain plus successful unregister; no kernel references remain.
            unsafe { ManuallyDrop::drop(&mut self.inner) };
        } else {
            QUARANTINED.fetch_add(1, Ordering::Relaxed);
        }
    }
}
#[repr(C)]
#[derive(Default)]
struct BufReg {
    addr: u64,
    entries: u32,
    group: u16,
    flags: u16,
    reserved: [u64; 3],
}
const _: () = {
    assert!(size_of::<BufReg>() == 40);
    assert!(std::mem::offset_of!(BufReg, group) == 12);
};
struct Pool {
    map: Map,
    buffers: Vec<Box<[u8]>>,
    ledger: BufferLedger,
    bytes: usize,
    tail: u16,
    registered: bool,
}
impl Pool {
    fn new(count: u16, bytes: usize) -> io::Result<Self> {
        let ledger = BufferLedger::new(count, bytes)?;
        // SAFETY: no arguments; libc returns actual runtime page size.
        unsafe extern "C" {
            fn getpagesize() -> c_int;
        }
        let page =
            usize::try_from(unsafe { getpagesize() }).map_err(|_| invalid("invalid page size"))?;
        if !page.is_power_of_two() {
            return Err(invalid("invalid page size"));
        }
        let len = (usize::from(count) * 16).div_ceil(page) * page;
        // SAFETY: anonymous private writable mapping; no fd; checked small positive length.
        let ptr = unsafe { mmap(std::ptr::null_mut(), len, 3, 0x22, -1, 0) };
        if ptr as isize == -1 {
            return Err(io::Error::last_os_error());
        }
        let Some(base) = NonNull::new(ptr.cast()) else {
            // SAFETY: successful null-address mapping is immediately unmapped, never dereferenced.
            unsafe { munmap(ptr, len) };
            return Err(invalid("null pool mapping"));
        };
        let map = Map { base, len };
        map.check::<AtomicU16>(14, 1)?;
        map.check::<u64>(0, usize::from(count) * 2)?;
        let buffers = (0..count)
            .map(|_| vec![0; bytes].into_boxed_slice())
            .collect();
        Ok(Self {
            map,
            buffers,
            ledger,
            bytes,
            tail: 0,
            registered: false,
        })
    }
    fn publish(&mut self, id: u16) -> io::Result<()> {
        if !self.registered {
            return Err(invalid("publish without registration"));
        }
        self.ledger.publish(id)?;
        let index = usize::from(self.tail) & (self.buffers.len() - 1);
        let offset = (index * 16) as u32;
        // Only these fields are written; descriptor0.resv is the live atomic tail.
        self.map
            .write(offset, 0, self.buffers[usize::from(id)].as_mut_ptr() as u64);
        self.map.write(offset + 8, 0, self.bytes as u32);
        self.map.write(offset + 12, 0, id);
        self.tail = self.tail.wrapping_add(1);
        // SAFETY: page-aligned mapping, offset14 validated; no non-atomic tail accesses.
        let tail = unsafe { &*self.map.base.as_ptr().add(14).cast::<AtomicU16>() };
        tail.store(self.tail, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_wake_recv_without_registered_pool() {
        use std::io::Write;
        let mut ring=MultishotRing::construct(8,None,false).unwrap();
        assert_eq!(ring.available_buffers(),0);
        let (socket,mut peer)=pair();
        let token=ring.queue(MultiOperation::WakeRecv {socket,buffer:vec![0;8].into()}).unwrap();
        peer.write_all(b"wake").unwrap();
        let done=next(&mut ring);
        assert_eq!(done.token,token);assert_eq!(done.kind,MultiKind::WakeRecv);
        assert_eq!(&*done.data,b"wake");assert!(!done.more);assert!(done.buffer_id.is_none());
        assert_eq!(ring.pending(),0);assert_eq!(ring.inner.buffer_bytes,0);
        ring.shutdown(std::time::Duration::from_secs(1)).unwrap();
    }
    fn inject_wake_cqe(ring:&mut MultishotRing,token:Token,result:i32,flags:u32) {
        // Synthetic CQ, never submitted to kernel; exercise production validation.
        let i=&mut *ring.inner;let cm=i.cq.as_ref().unwrap_or(&i.sq);
        let tail=cm.atomic(i.params.cq_off.tail).load(Ordering::Relaxed);
        cm.write(i.params.cq_off.cqes,(tail&(i.params.cq_entries-1)) as usize,Cqe {user_data:token.0,res:result,flags});
        cm.atomic(i.params.cq_off.tail).store(tail.wrapping_add(1),Ordering::Release);
    }
    #[test]
    fn wake_invalid_flags_and_oversize_retain_target() {
        for (result,flags) in [(1,1),(1,MORE),(9,0)] {
            let mut ring=MultishotRing::construct(8,None,false).unwrap();let (socket,_peer)=pair();
            let token=ring.inner.slots.insert(MultiOperation::WakeRecv {socket,buffer:vec![0;8].into()}).unwrap();ring.inner.buffer_bytes=8;
            inject_wake_cqe(&mut ring,token,result,flags);
            assert!(ring.completion().is_err());assert!(ring.inner.poisoned);
            assert_eq!(ring.pending(),1);assert_eq!(ring.inner.buffer_bytes,8);
            let before=QUARANTINED.load(Ordering::Relaxed);drop(ring);
            assert!(QUARANTINED.load(Ordering::Relaxed)>before);
        }
    }
    #[test]
    fn wake_cancel_ack_does_not_release_original() {
        let mut ring=MultishotRing::construct(8,None,false).unwrap();let (socket,_peer)=pair();
        let target=ring.inner.slots.insert(MultiOperation::WakeRecv {socket,buffer:vec![0;8].into()}).unwrap();ring.inner.buffer_bytes=8;
        let cancel=ring.inner.slots.insert(MultiOperation::Cancel(target)).unwrap();
        inject_wake_cqe(&mut ring,cancel,0,0);assert_eq!(ring.completion().unwrap().unwrap().kind,MultiKind::Cancel);
        assert_eq!(ring.pending(),1);assert_eq!(ring.inner.buffer_bytes,8);
        inject_wake_cqe(&mut ring,target,-125,SOCK_NONEMPTY);
        let done=ring.completion().unwrap().unwrap();assert!(done.data.is_empty());assert!(!done.more);
        assert_eq!(ring.pending(),0);assert_eq!(ring.inner.buffer_bytes,0);
        ring.shutdown(std::time::Duration::from_secs(1)).unwrap();
    }
    #[test]
    fn descriptor_tail_overlay_wrap_and_pattern_reuse() {
        // Actual mmap/publication code with an explicitly simulated consumer;
        // no kernel registration and no claim of kernel memory-order verification.
        let mut pool = Pool::new(2, 8).unwrap();
        pool.registered = true;
        for n in 0..131_080u32 {
            let id = (n % 2) as u16;
            let index = usize::from(pool.tail) & 1;
            pool.publish(id).unwrap();
            let offset = (index * 16) as u32;
            let addr: u64 = pool.map.read(offset, 0);
            let len: u32 = pool.map.read(offset + 8, 0);
            let actual_id: u16 = pool.map.read(offset + 12, 0);
            assert_eq!(addr, pool.buffers[usize::from(id)].as_ptr() as u64);
            assert_eq!(len, 8);
            assert_eq!(actual_id, id);
            // SAFETY: checked AtomicU16 location; same atomic publication field.
            let published = unsafe { &*pool.map.base.as_ptr().add(14).cast::<AtomicU16>() }
                .load(Ordering::Acquire);
            assert_eq!(published, (n + 1) as u16);
            pool.ledger
                .selected(8, 1 | MORE | (u32::from(id) << 16))
                .unwrap();
            pool.buffers[usize::from(id)].fill((n & 255) as u8);
            let copy = pool.buffers[usize::from(id)].clone();
            pool.buffers[usize::from(id)].fill(0xcc);
            assert_eq!(&*copy, &[(n & 255) as u8; 8]);
        }
        pool.registered = false;
    }
    fn next(ring: &mut MultishotRing) -> MultiCompletion {
        let start = std::time::Instant::now();
        loop {
            ring.submit(false).unwrap();
            if let Some(c) = ring.completion().unwrap() {
                return c;
            }
            assert!(
                start.elapsed() < std::time::Duration::from_secs(3),
                "CQE timeout"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (socket, _) = listener.accept().unwrap();
        (socket, peer)
    }
    #[test]
    #[ignore = "requires actual multishot receive and send"]
    fn native_delayed_short_tx_preserves_copy_during_rx_recycling() {
        use std::io::Write;
        let (socket, mut peer) = pair();
        unsafe extern "C" {
            fn setsockopt(
                fd: c_int,
                level: c_int,
                option: c_int,
                value: *const c_void,
                len: u32,
            ) -> c_int;
        }
        let small: c_int = 1024;
        // SAFETY: live socket, SOL_SOCKET/SO_SNDBUF, correctly sized initialized int.
        assert_eq!(
            unsafe {
                setsockopt(
                    socket.as_raw_fd(),
                    1,
                    7,
                    (&small as *const c_int).cast(),
                    size_of::<c_int>() as u32,
                )
            },
            0
        );
        let mut ring = MultishotRing::new(8, 2, 8).unwrap();
        let rx = ring
            .queue(MultiOperation::Recv(socket.try_clone().unwrap()))
            .unwrap();
        let tx = ring
            .queue(MultiOperation::Send {
                socket: socket.try_clone().unwrap(),
                buffer: vec![0x5a; 1024 * 1024].into_boxed_slice(),
            })
            .unwrap();
        peer.write_all(&[0x35; 8]).unwrap();
        let mut sent = None;
        let mut received = false;
        while sent.is_none() || !received {
            let c = next(&mut ring);
            if c.token == tx {
                assert!(
                    c.result > 0 && c.result < 1024 * 1024,
                    "expected short send with tiny SO_SNDBUF"
                );
                sent = Some(c.result as usize);
            } else {
                assert_eq!(c.token, rx);
                assert!(c.more);
                assert_eq!(&*c.data, &[0x35; 8]);
                let id = c.buffer_id.unwrap();
                // SAFETY is established by production completion's ledger transition;
                // this test mutates only application-owned selected bytes.
                ring.inner.pool.as_mut().unwrap().buffers[usize::from(id)].fill(0xcc);
                assert_eq!(&*c.data, &[0x35; 8]);
                ring.recycle(id).unwrap();
                received = true;
            }
        }
        let remaining = 1024 * 1024 - sent.unwrap();
        // An owned delayed send remains independent from every recycled RX pattern.
        let pending = ring
            .queue(MultiOperation::Send {
                socket,
                buffer: vec![0x5a; remaining].into_boxed_slice(),
            })
            .unwrap();
        for pattern in 0..32u8 {
            peer.write_all(&[pattern; 8]).unwrap();
            loop {
                let c = next(&mut ring);
                if c.token == pending {
                    continue;
                }
                assert_eq!(c.token, rx);
                assert_eq!(&*c.data, &[pattern; 8]);
                ring.recycle(c.buffer_id.unwrap()).unwrap();
                break;
            }
        }
        use std::io::Read;
        peer.set_read_timeout(Some(std::time::Duration::from_secs(3)))
            .unwrap();
        let mut sent_prefix = vec![0; sent.unwrap()];
        peer.read_exact(&mut sent_prefix).unwrap();
        assert!(sent_prefix.iter().all(|byte| *byte == 0x5a));
        ring.shutdown(std::time::Duration::from_secs(3)).unwrap();
        assert_eq!(ring.pending(), 0);
    }
    #[test]
    #[ignore = "requires actual multishot operations and descriptor churn"]
    fn native_disconnect_cancel_races_generation_and_sq_backpressure() {
        use std::io::Write;
        let mut prior = None;
        let mut descriptors = std::collections::BTreeSet::new();
        let mut reused = false;
        let mut ring = MultishotRing::new(2, 2, 8).unwrap();
        for n in 0..64 {
            let (socket, mut peer) = pair();
            reused |= !descriptors.insert(socket.as_raw_fd());
            let token = ring.queue(MultiOperation::Recv(socket)).unwrap();
            assert_ne!(prior, Some(token));
            prior = Some(token);
            let nop = ring.nop().unwrap();
            let returned = ring.queue(MultiOperation::Nop).unwrap_err();
            assert_eq!(returned.0.kind(), io::ErrorKind::WouldBlock);
            peer.write_all(&[n; 8]).unwrap();
            let mut live = true;
            let mut nop_live = true;
            while nop_live {
                let c = next(&mut ring);
                if c.token == nop {
                    nop_live = false;
                } else {
                    assert_eq!(c.token, token);
                    live = c.more;
                    if let Some(id) = c.buffer_id {
                        ring.recycle(id).unwrap();
                    }
                }
            }
            let cancel = live.then(|| ring.queue(MultiOperation::Cancel(token)).unwrap());
            drop(peer);
            let mut cancel_live = cancel.is_some();
            while live || cancel_live {
                let c = next(&mut ring);
                if Some(c.token) == cancel {
                    cancel_live = false;
                } else {
                    assert_eq!(c.token, token);
                    live = c.more;
                }
                if let Some(id) = c.buffer_id {
                    ring.recycle(id).unwrap();
                }
            }
            assert_eq!(ring.pending(), 0);
        }
        assert!(reused, "fixture must actually reuse an fd");
        ring.shutdown(std::time::Duration::from_secs(3)).unwrap();
    }
    #[test]
    #[ignore = "requires actual provided-ring registration"]
    fn native_idle_drop_post_register_failure_and_closed_admission() {
        let count = || std::fs::read_dir("/proc/self/fd").unwrap().count();
        let before = count();
        for _ in 0..16 {
            drop(MultishotRing::new(8, 2, 8).unwrap());
            let failed: io::Result<()> = (|| {
                let _registered = MultishotRing::new(8, 2, 8)?;
                Err(io::Error::other("post-registration constructor failpoint"))
            })();
            assert!(failed.is_err());
            let mut ring = MultishotRing::new(8, 2, 8).unwrap();
            ring.shutdown(std::time::Duration::from_secs(1)).unwrap();
            assert!(ring.queue(MultiOperation::Nop).is_err());
            assert!(ring.recycle(0).is_err());
            ring.shutdown(std::time::Duration::from_secs(1)).unwrap();
        }
        assert_eq!(count(), before);
    }
    #[test]
    #[ignore = "requires native registration; isolated child tests fatal quarantine"]
    fn native_unregister_failure_quarantines() {
        const CHILD: &str = "STRATUM_P16_QUARANTINE_CHILD";
        if std::env::var_os(CHILD).is_some() {
            let mut ring = MultishotRing::new(8, 2, 8).unwrap();
            ring.inner.fail_unregister = true;
            assert!(ring.shutdown(std::time::Duration::from_secs(1)).is_err());
            assert!(ring.inner.pool.as_ref().unwrap().registered);
            let before = QUARANTINED.load(Ordering::Relaxed);
            drop(ring);
            assert_eq!(QUARANTINED.load(Ordering::Relaxed), before + 1);
            return;
        }
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "linux::multishot::tests::native_unregister_failure_quarantines",
                "--ignored",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(result.success());
    }
}
