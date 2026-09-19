use crate::{Error, MAX_GROUP};
#[cfg(test)]
std::thread_local! { static FAIL_ALLOC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::ptr::NonNull;

/// Unique initialized allocation; pointer and matching layout never escape ownership.
pub struct Aligned {
    ptr: NonNull<u8>,
    layout: Layout,
}
impl Aligned {
    pub fn new(size: usize, alignment: usize) -> Result<Self, Error> {
        if size == 0 || size > MAX_GROUP || !alignment.is_power_of_two() || alignment > MAX_GROUP {
            return Err(Error::Invalid("allocation layout"));
        }
        let layout = Layout::from_size_align(size, alignment).map_err(|_| Error::Allocation)?;
        // SAFETY: nonzero validated layout; null is handled without constructing a slice.
        #[cfg(not(test))]
        let raw = unsafe { alloc_zeroed(layout) };
        #[cfg(test)]
        let raw = if FAIL_ALLOC.with(|f| f.replace(false)) {
            std::ptr::null_mut()
        } else {
            // SAFETY: same validated nonzero layout as the production branch.
            unsafe { alloc_zeroed(layout) }
        };
        let ptr = NonNull::new(raw).ok_or(Error::Allocation)?;
        Ok(Self { ptr, layout })
    }
    pub fn bytes(&self) -> &[u8] {
        // SAFETY: allocation is initialized for layout.size(), live and borrowed.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.layout.size()) }
    }
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        // SAFETY: exclusive borrow of the unique owner; no other mutable view exists.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.layout.size()) }
    }
}
impl Drop for Aligned {
    fn drop(&mut self) {
        // SAFETY: ptr came from alloc_zeroed with this exact layout and is freed once.
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn null_allocation_is_recoverable() {
        FAIL_ALLOC.with(|f| f.set(true));
        assert!(matches!(Aligned::new(4096, 4096), Err(Error::Allocation)));
        let b = Aligned::new(4096, 4096).unwrap();
        assert!(b.bytes().iter().all(|&b| b == 0));
    }
}
