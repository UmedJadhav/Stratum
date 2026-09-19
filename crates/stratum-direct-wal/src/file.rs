use crate::{Alignment, Backend, Error};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};

use std::path::Path;
#[derive(Debug, Clone, Copy)]
pub enum Mode {
    Buffered { group_alignment: usize },
    Direct,
}
/// Locked buffered recovery handle, optional direct descriptor, retained directory.
/// No buffered writes overlap direct writes. Recovery completes before submission.
pub struct FileBackend {
    reader: File,
    writer: File,
    _directory: File,
    alignment: Alignment,
}
impl FileBackend {
    pub fn open(path: impl AsRef<Path>, mode: Mode) -> Result<Self, Error> {
        let path = path.as_ref();
        let directory = File::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
        let reader = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        reader
            .try_lock()
            .map_err(|e| Error::Io(io::Error::other(e)))?;
        let (writer, alignment) = match mode {
            Mode::Buffered { group_alignment } => {
                (reader.try_clone()?, Alignment::new(1, group_alignment)?)
            }
            Mode::Direct => direct(&reader)?,
        };
        writer.sync_all()?;
        directory.sync_all()?;
        Ok(Self {
            reader,
            writer,
            _directory: directory,
            alignment,
        })
    }
}
impl Read for FileBackend {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.reader.read(b)
    }
}
impl Backend for FileBackend {
    fn alignment(&self) -> Alignment {
        self.alignment
    }
    fn write_at(&mut self, b: &[u8], offset: u64) -> io::Result<usize> {
        calls::write_once(&self.writer, b, offset)
    }
    fn sync(&mut self) -> io::Result<()> {
        calls::sync_once(&self.writer)
    }
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.writer.set_len(len)
    }
}
#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
)))]
fn direct(_: &File) -> Result<(File, Alignment), Error> {
    Err(Error::Unsupported(
        "direct I/O requires Linux aarch64/x86_64 statx DIOALIGN",
    ))
}
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[allow(unsafe_code)]
fn direct(file: &File) -> Result<(File, Alignment), Error> {
    use std::os::{fd::AsRawFd, unix::fs::OpenOptionsExt};
    // Linux UAPI struct statx is 256 bytes, aligned to 8, with stable prefix fields.
    // A raw initialized buffer avoids coupling to newer optional trailing fields.
    #[repr(C, align(8))]
    struct Statx([u8; 256]);
    unsafe extern "C" {
        fn statx(
            fd: i32,
            path: *const std::ffi::c_char,
            flags: i32,
            mask: u32,
            out: *mut Statx,
        ) -> i32;
    }
    let mut out = Statx([0; 256]);
    // SAFETY: live fd, NUL-terminated empty path, AT_EMPTY_PATH; exclusive 256-byte
    // aligned output valid for the call. No pointer survives the synchronous call.
    let result = unsafe { statx(file.as_raw_fd(), c"".as_ptr(), 0x1000, 0x2000, &mut out) };
    if result != 0 {
        return Err(Error::Io(io::Error::last_os_error()));
    }
    let field = |n| u32::from_ne_bytes(out.0[n..n + 4].try_into().expect("statx fixed field"));
    if field(0) & 0x2000 == 0 || field(152) == 0 || field(156) == 0 {
        return Err(Error::Unsupported("statx did not report usable DIOALIGN"));
    }
    let alignment = Alignment::new(field(152) as usize, field(156) as usize)?;
    #[cfg(target_arch = "aarch64")]
    let flag = 0x10000;
    #[cfg(target_arch = "x86_64")]
    let flag = 0x4000;
    // Reopen the locked inode, not a pathname that could identify a different file.
    let writer = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(flag)
        .open(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    Ok((writer, alignment))
}

// The only submission FFI boundary. All retries belong to Writer's counted loop.
#[cfg(not(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
)))]
compile_error!("FileBackend currently requires 64-bit Linux or macOS");
#[allow(unsafe_code)]
mod calls {
    use super::*;
    use std::os::fd::AsRawFd;
    unsafe extern "C" {
        fn pwrite(fd: i32, buf: *const std::ffi::c_void, count: usize, offset: i64) -> isize;
        fn fsync(fd: i32) -> i32;
    }
    pub(super) fn write_once(file: &File, b: &[u8], offset: u64) -> io::Result<usize> {
        let offset = i64::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds off_t"))?;
        // SAFETY: live borrowed fd and readable slice for the entire synchronous
        // call; 64-bit POSIX off_t, no retained pointer, checked offset conversion.
        let n = unsafe { pwrite(file.as_raw_fd(), b.as_ptr().cast(), b.len(), offset) };
        if n < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }
    pub(super) fn sync_once(file: &File) -> io::Result<()> {
        // SAFETY: borrowed File owns a live descriptor for the duration of fsync.
        if unsafe { fsync(file.as_raw_fd()) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}
