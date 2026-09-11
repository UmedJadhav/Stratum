//! The only raw mapping boundary. No disk parsing belongs here.
use std::{
    fs::File,
    io,
    path::Path,
    ptr::NonNull,
    sync::atomic::{AtomicU64, Ordering},
};

static OPENED: AtomicU64 = AtomicU64::new(0);
static CLOSED: AtomicU64 = AtomicU64::new(0);
static CLOSE_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Process-wide mapping diagnostics; counters saturate.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MappingWork {
    /// Successful mappings, including owners later rejected by validation.
    pub opened: u64,
    /// Successful unmaps, including constructor cleanup.
    pub closed: u64,
    /// Failed unmaps; these are resource leaks and must not be ignored in tests.
    pub close_failures: u64,
}
fn increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(1))
    });
}
/// Snapshot diagnostics (not an atomic multi-counter transaction).
pub fn mapping_work() -> MappingWork {
    MappingWork {
        opened: OPENED.load(Ordering::Relaxed),
        closed: CLOSED.load(Ordering::Relaxed),
        close_failures: CLOSE_FAILURES.load(Ordering::Relaxed),
    }
}

/// Owner of one immutable OS mapping. Byte slices borrow this owner.
#[derive(Debug)]
pub struct Mapping {
    base: NonNull<u8>,
    len: usize,
}
// SAFETY: construction requires that no writer changes the backing inode during
// this lifetime. Read-only bytes can therefore be read concurrently. Moving the
// owner changes no mapped address; Drop runs only after all borrows are gone.
unsafe impl Send for Mapping {}
// SAFETY: shared access only creates immutable owner-bound slices. There is no
// cursor or writable API, and the immutable-inode constructor contract persists.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// Map a nonempty regular immutable file, admitting length before mmap.
    ///
    /// # Safety
    /// The underlying inode must not be modified or truncated until this owner
    /// is dropped. This applies to every process and every hard-link alias.
    /// Unlinking/renaming is allowed. MAP_PRIVATE does not enforce immutability.
    /// # Errors
    /// Returns I/O/unsupported errors, or invalid data for empty/oversized files.
    pub unsafe fn open(path: impl AsRef<Path>, max_bytes: u64) -> io::Result<Self> {
        let file = File::open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() == 0 || metadata.len() > max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "mapping requires admitted nonempty regular file",
            ));
        }
        let len = usize::try_from(metadata.len())
            .ok()
            .filter(|n| *n <= isize::MAX as usize)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "mapping length exceeds addressable slice",
                )
            })?;
        // SAFETY: caller supplies the immutable-inode lifetime contract; file and
        // checked nonzero slice length are valid until mmap has acquired the inode.
        unsafe { Self::map(&file, len) }
    }

    #[cfg(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    ))]
    unsafe fn map(file: &File, len: usize) -> io::Result<Self> {
        use std::os::fd::AsRawFd;
        // SAFETY: valid fd, offset zero (page aligned), nonzero admitted length,
        // native 64-bit ABI, null address hint, read-only private mapping.
        let raw = unsafe { mmap(std::ptr::null_mut(), len, 1, 2, file.as_raw_fd(), 0) };
        if raw == usize::MAX as *mut std::ffi::c_void {
            return Err(io::Error::last_os_error());
        }
        increment(&OPENED);
        let Some(base) = NonNull::new(raw.cast::<u8>()) else {
            // SAFETY: mmap succeeded; even address zero must be released exactly
            // once. We reject it because Rust slice pointers must be nonnull.
            record_unmap(unsafe { munmap(raw, len) });
            return Err(io::Error::other("mmap returned a null base"));
        };
        Ok(Self { base, len })
    }
    #[cfg(not(all(
        target_pointer_width = "64",
        any(target_os = "linux", target_os = "macos")
    )))]
    unsafe fn map(_file: &File, _len: usize) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mmap requires 64-bit Linux or macOS",
        ))
    }

    /// Borrow admitted bytes. No view can outlive this owner.
    pub fn bytes(&self) -> &[u8] {
        // SAFETY: mmap returned a live nonnull, contiguous mapping with len in
        // 1..=isize::MAX. u8 requires alignment one and every bit pattern is valid.
        // The unsafe constructor forbids backing mutation/truncation. The slice
        // lifetime is tied to &self; Drop cannot unmap while it is borrowed.
        unsafe { std::slice::from_raw_parts(self.base.as_ptr(), self.len) }
    }
}
fn record_unmap(result: i32) {
    if result == 0 {
        increment(&CLOSED);
    } else {
        increment(&CLOSE_FAILURES);
    }
}
impl Drop for Mapping {
    fn drop(&mut self) {
        #[cfg(all(
            target_pointer_width = "64",
            any(target_os = "linux", target_os = "macos")
        ))]
        // SAFETY: this owner alone holds the original mmap base and exact length.
        // It is not Clone. Rust prevents Drop until all borrowed views end.
        record_unmap(unsafe { munmap(self.base.as_ptr().cast(), self.len) });
    }
}
#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
unsafe extern "C" {
    unsafe fn mmap(
        address: *mut std::ffi::c_void,
        length: usize,
        protection: i32,
        flags: i32,
        fd: i32,
        offset: i64,
    ) -> *mut std::ffi::c_void;
    unsafe fn munmap(address: *mut std::ffi::c_void, length: usize) -> i32;
}

impl AsRef<[u8]> for Mapping {
    fn as_ref(&self) -> &[u8] {
        self.bytes()
    }
}

impl Mapping {
    /// Linux experiment: discard this mapping's page-table entries. This does
    /// not evict the OS file cache or make the next access storage-cold.
    /// # Errors
    /// Returns the actual madvise error; other targets are Unsupported.
    pub fn discard_resident_pages(&self) -> io::Result<()> {
        #[cfg(all(target_pointer_width = "64", target_os = "linux"))]
        {
            // SAFETY: original page-aligned live mapping and exact length.
            // MADV_DONTNEED changes residency, never the immutable file bytes.
            // References remain valid; subsequent reads fault pages back in.
            let result = unsafe { madvise(self.base.as_ptr().cast(), self.len, 4) };
            if result != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        #[cfg(not(all(target_pointer_width = "64", target_os = "linux")))]
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "page-refault experiment is Linux-only",
        ))
    }
}
#[cfg(all(target_pointer_width = "64", target_os = "linux"))]
unsafe extern "C" {
    unsafe fn madvise(address: *mut std::ffi::c_void, length: usize, advice: i32) -> i32;
}

#[cfg(all(
    test,
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
mod tests {
    use super::*;
    #[test]
    fn real_mmap_failure_never_constructs_owner() {
        let directory = File::open(env!("CARGO_MANIFEST_DIR")).unwrap();
        // SAFETY: a directory descriptor cannot back an ordinary file mapping;
        // this tests actual syscall failure with valid arguments, not a fake errno.
        let result = unsafe { Mapping::map(&directory, 64) };
        assert!(result.is_err(), "directory must not produce a mapping");
        println!("actual mmap(directory) failure: {:?}", result.unwrap_err());
    }
}
