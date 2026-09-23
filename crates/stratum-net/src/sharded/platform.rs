//! Reviewed calling-thread affinity boundary; no pointer survives a syscall.
use std::io;
unsafe extern "C" {
    fn sched_getaffinity(pid: i32, size: usize, mask: *mut usize) -> i32;
    fn sched_setaffinity(pid: i32, size: usize, mask: *const usize) -> i32;
}
fn mask() -> io::Result<Vec<usize>> {
    let mut bytes = 128;
    loop {
        let mut mask = vec![0usize; bytes / size_of::<usize>()];
        // SAFETY: initialized, usize-aligned writable allocation of exactly bytes;
        // pid0 selects only this calling thread; libc retains no pointer.
        if unsafe { sched_getaffinity(0, bytes, mask.as_mut_ptr()) } == 0 {
            return Ok(mask);
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(22) || bytes == 128 * 1024 {
            return Err(error);
        }
        bytes *= 2;
    }
}
fn cpus(mask: &[usize]) -> Vec<u32> {
    mask.iter()
        .enumerate()
        .flat_map(|(word, bits)| {
            (0..usize::BITS).filter_map(move |bit| {
                (bits & (1usize << bit) != 0)
                    .then_some((word * usize::BITS as usize + bit as usize) as u32)
            })
        })
        .collect()
}
pub(super) fn allowed() -> io::Result<Vec<u32>> {
    Ok(cpus(&mask()?))
}
/// Retain original mask; explicit restore reports failures, Drop is fallback only.
pub(super) struct Affinity {
    original: Option<Vec<usize>>,
    _calling_thread: std::marker::PhantomData<std::rc::Rc<()>>,
}
impl Affinity {
    pub fn pin(cpu: u32) -> io::Result<Self> {
        let original = mask()?;
        if !cpus(&original).contains(&cpu) {
            return Err(io::Error::other("CPU is not allowed"));
        }
        let mut guard = Self {
            original: Some(original),
            _calling_thread: std::marker::PhantomData,
        };
        let mut selected = vec![0usize; guard.original.as_ref().expect("stored mask").len()];
        selected[cpu as usize / usize::BITS as usize] |= 1usize << (cpu % usize::BITS);
        apply(&selected)?;
        if cpus(&mask()?) != [cpu] {
            guard.restore()?;
            return Err(io::Error::other("affinity read-back differs"));
        }
        Ok(guard)
    }
    pub fn restore(&mut self) -> io::Result<()> {
        if let Some(original) = &self.original {
            apply(original)?;
            self.original = None;
        }
        Ok(())
    }
}
fn apply(mask: &[usize]) -> io::Result<()> {
    // SAFETY: aligned initialized mask, checked allocation length; kernel reads
    // synchronously for pid0 and retains no pointer after the call returns.
    if unsafe { sched_setaffinity(0, std::mem::size_of_val(mask), mask.as_ptr()) } < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
impl Drop for Affinity {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pin_readback_and_restore_calling_thread() {
        let before = allowed().unwrap();
        let mut guard = Affinity::pin(
            *before
                .first()
                .expect("Linux returned an empty allowed CPU set"),
        )
        .unwrap();
        assert_eq!(allowed().unwrap(), [before[0]]);
        guard.restore().unwrap();
        assert_eq!(allowed().unwrap(), before);
    }
}
