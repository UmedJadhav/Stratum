//! Minimal Linux 5.15 io_uring UAPI definitions.
#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct SqOffsets {
    pub head: u32,
    pub tail: u32,
    pub ring_mask: u32,
    pub ring_entries: u32,
    pub flags: u32,
    pub dropped: u32,
    pub array: u32,
    pub resv1: u32,
    pub resv2: u64,
}
#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct CqOffsets {
    pub head: u32,
    pub tail: u32,
    pub ring_mask: u32,
    pub ring_entries: u32,
    pub overflow: u32,
    pub cqes: u32,
    pub flags: u32,
    pub resv1: u32,
    pub resv2: u64,
}
#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct Params {
    pub sq_entries: u32,
    pub cq_entries: u32,
    pub flags: u32,
    pub sq_thread_cpu: u32,
    pub sq_thread_idle: u32,
    pub features: u32,
    pub wq_fd: u32,
    pub resv: [u32; 3],
    pub sq_off: SqOffsets,
    pub cq_off: CqOffsets,
}
#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct Sqe {
    pub opcode: u8,
    pub flags: u8,
    pub ioprio: u16,
    pub fd: i32,
    pub off: u64,
    pub addr: u64,
    pub len: u32,
    pub op_flags: u32,
    pub user_data: u64,
    pub buf_index: u16,
    pub personality: u16,
    pub splice_fd_in: i32,
    pub pad: [u64; 2],
}
#[repr(C)]
#[derive(Default, Clone, Copy)]
pub struct Cqe {
    pub user_data: u64,
    pub res: i32,
    pub flags: u32,
}
pub const SETUP: i64 = 425;
pub const ENTER: i64 = 426;
pub const SINGLE_MMAP: u32 = 1;
pub const SQ_CQ_OVERFLOW: u32 = 1 << 1;
pub const SQ_RING: i64 = 0;
pub const CQ_RING: i64 = 0x8000000;
pub const SQES: i64 = 0x10000000;
pub const GETEVENTS: u32 = 1;
pub const NOP: u8 = 0;
pub const ACCEPT: u8 = 13;
pub const CANCEL: u8 = 14;
pub const SEND: u8 = 26;
pub const RECV: u8 = 27;
pub const CLOEXEC: u32 = 0x80000;
// Linux 6.x may return this informational flag on terminal recv/accept CQEs.
pub const SOCK_NONEMPTY: u32 = 1 << 2;
pub const NOSIGNAL: u32 = 0x4000;
const _: () = {
    assert!(size_of::<Params>() == 120);
    assert!(align_of::<Params>() == 8);
    assert!(std::mem::offset_of!(Params, sq_off) == 40);
    assert!(std::mem::offset_of!(Params, cq_off) == 80);
    assert!(size_of::<SqOffsets>() == 40);
    assert!(size_of::<CqOffsets>() == 40);
    assert!(size_of::<Sqe>() == 64);
    assert!(align_of::<Sqe>() == 8);
    assert!(std::mem::offset_of!(Sqe, fd) == 4);
    assert!(std::mem::offset_of!(Sqe, off) == 8);
    assert!(std::mem::offset_of!(Sqe, addr) == 16);
    assert!(std::mem::offset_of!(Sqe, len) == 24);
    assert!(std::mem::offset_of!(Sqe, op_flags) == 28);
    assert!(std::mem::offset_of!(Sqe, user_data) == 32);
    assert!(size_of::<Cqe>() == 16);
    assert!(align_of::<Cqe>() == 8);
    assert!(std::mem::offset_of!(Cqe, res) == 8);
    assert!(std::mem::offset_of!(Cqe, flags) == 12);
};
