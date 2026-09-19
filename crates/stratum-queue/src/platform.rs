//! Standard primitives; the separate Loom harness replaces this whole adapter.
#![forbid(unsafe_code)]
pub(crate) use std::sync::RwLock;
pub(crate) use std::sync::atomic::{AtomicUsize, Ordering};
pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);
impl<T> UnsafeCell<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(std::cell::UnsafeCell::new(value))
    }
    pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}
