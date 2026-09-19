//! Native counterparts of the Loom tracked cell API. Unsafe dereference is kept
//! in ebr.rs; this module only wraps pointers and synchronization types.
#![forbid(unsafe_code)]
pub(crate) use std::sync::Mutex;
pub(crate) use std::sync::atomic::{AtomicPtr, Ordering};
pub(crate) struct UnsafeCell<T>(std::cell::UnsafeCell<T>);
pub(crate) struct ConstPtr<T>(*const T);
impl<T> UnsafeCell<T> {
    pub(crate) fn new(value: T) -> Self {
        Self(std::cell::UnsafeCell::new(value))
    }
    pub(crate) fn get(&self) -> ConstPtr<T> {
        ConstPtr(self.0.get())
    }
    pub(crate) fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
        f(self.0.get())
    }
}
impl<T> ConstPtr<T> {
    pub(crate) fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
        f(self.0)
    }
}
