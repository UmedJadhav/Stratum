use crate::platform::{AtomicUsize, Ordering, RwLock, UnsafeCell};
use std::mem::MaybeUninit;

/// Layout of the two reservation counters (slot layout is unchanged).
#[derive(Clone, Copy, Debug)]
pub enum Layout {
    Compact,
    Padded,
}
/// Capacity must be a power of two, at least two, and at most usize::MAX / 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapacityError;
impl std::fmt::Display for CapacityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("capacity must be a power of two in 2..=usize::MAX/2")
    }
}
impl std::error::Error for CapacityError {}
#[repr(align(128))]
struct Padded(AtomicUsize);
enum Counters {
    Compact([AtomicUsize; 2]),
    Padded(Box<[Padded; 2]>),
}
impl Counters {
    fn new(layout: Layout) -> Self {
        match layout {
            Layout::Compact => Self::Compact([AtomicUsize::new(0), AtomicUsize::new(0)]),
            Layout::Padded => Self::Padded(Box::new([
                Padded(AtomicUsize::new(0)),
                Padded(AtomicUsize::new(0)),
            ])),
        }
    }
    fn head(&self) -> &AtomicUsize {
        match self {
            Self::Compact(c) => &c[0],
            Self::Padded(c) => &c[0].0,
        }
    }
    fn tail(&self) -> &AtomicUsize {
        match self {
            Self::Compact(c) => &c[1],
            Self::Padded(c) => &c[1].0,
        }
    }
}
struct Slot<T> {
    sequence: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

/// Fixed-capacity, owned-value MPMC queue.
///
/// `try_push`/`try_pop` can report unavailability under contention or a paused
/// reservation. `None` is NOT a global empty snapshot or a shutdown signal.
/// Successful values follow reservation order. A stalled producer obstructs
/// the head even when later pushes finish. No strict linearizable-empty,
/// lock-free, wait-free, or fairness guarantee is made. A shared RwLock gate
/// prevents finite-counter ABA; acquisition uses `try_*`, never waits for a lock.
/// Memory is O(capacity * size_of::<T>()), excluding memory owned by T.
pub struct Queue<T> {
    slots: Box<[Slot<T>]>,
    counters: Counters,
    epoch: RwLock<()>,
    limit: usize,
}
// SAFETY: T is transferred, never shared by reference. Successful ticket CAS
// uniquely owns its slot, and sequence acquire/release transfers byte access.
// Epoch read guards exclude rollover while any stale ticket may still exist.
// Destruction requires exclusive ownership. UnsafeCell pointers never escape accesses.
unsafe impl<T: Send> Sync for Queue<T> {}
// SAFETY: moving the owner transfers its fixed allocation and all owned T;
// no payload references or raw pointers escape, and T is Send.
unsafe impl<T: Send> Send for Queue<T> {}
impl<T> Queue<T> {
    /// Allocate slots. Allocator failure follows standard allocation behavior.
    /// # Errors
    /// Returns `CapacityError` for invalid capacities.
    pub fn new(capacity: usize, layout: Layout) -> Result<Self, CapacityError> {
        if capacity < 2 || !capacity.is_power_of_two() || capacity > usize::MAX / 2 {
            return Err(CapacityError);
        }
        Ok(Self {
            slots: (0..capacity)
                .map(|i| Slot {
                    sequence: AtomicUsize::new(i),
                    value: UnsafeCell::new(MaybeUninit::uninit()),
                })
                .collect(),
            counters: Counters::new(layout),
            epoch: RwLock::new(()),
            limit: usize::MAX - (capacity - 1),
        })
    }
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }
    /// Returns the original value if no slot can be acquired now.
    /// # Errors
    /// `Err(value)` means no ownership was transferred. Retry or retain it.
    pub fn try_push(&self, value: T) -> Result<(), T> {
        self.push_inner(value, || {})
    }
    fn push_inner(&self, value: T, reserved: impl FnOnce()) -> Result<(), T> {
        let Ok(guard) = self.epoch.try_read() else {
            return Err(value);
        };
        let mut pos = self.counters.tail().load(Ordering::Relaxed);
        loop {
            if pos >= self.limit {
                drop(guard);
                self.rollover();
                return Err(value);
            }
            let slot = &self.slots[pos & (self.capacity() - 1)];
            let seq = slot.sequence.load(Ordering::Acquire);
            if seq < pos {
                return Err(value);
            }
            if seq == pos {
                match self.counters.tail().compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        reserved();
                        // SAFETY: this ticket's sole producer owns uninitialized
                        // storage. Acquire of the free sequence observes the prior
                        // consumer's move-out. Allocation stays alive under &self.
                        slot.value.with_mut(|ptr| unsafe {
                            (*ptr).write(value);
                        });
                        slot.sequence.store(pos + 1, Ordering::Release);
                        return Ok(());
                    }
                    Err(next) => pos = next,
                }
            } else {
                pos = self.counters.tail().load(Ordering::Relaxed);
            }
        }
    }
    /// Move the head value out, or report temporary unavailability.
    pub fn try_pop(&self) -> Option<T> {
        let _guard = self.epoch.try_read().ok()?;
        let mut pos = self.counters.head().load(Ordering::Relaxed);
        loop {
            let slot = &self.slots[pos & (self.capacity() - 1)];
            let seq = slot.sequence.load(Ordering::Acquire);
            if seq < pos + 1 {
                return None;
            }
            if seq == pos + 1 {
                match self.counters.head().compare_exchange_weak(
                    pos,
                    pos + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // SAFETY: acquire observed producer publication, so T is
                        // initialized. Unique head CAS gives sole move-out rights.
                        // No next producer may overwrite until the release below.
                        let value = slot
                            .value
                            .with_mut(|ptr| unsafe { (*ptr).assume_init_read() });
                        slot.sequence
                            .store(pos + self.capacity(), Ordering::Release);
                        return Some(value);
                    }
                    Err(next) => pos = next,
                }
            } else {
                pos = self.counters.head().load(Ordering::Relaxed);
            }
        }
    }
    fn rollover(&self) {
        let Ok(_exclusive) = self.epoch.try_write() else {
            return;
        };
        let head = self.counters.head().load(Ordering::Relaxed);
        if head != self.limit || head != self.counters.tail().load(Ordering::Relaxed) {
            return;
        }
        // Exclusive epoch access proves no stale ticket or payload access survives.
        // Equal drained counters prove every slot is uninitialized. Reset only
        // metadata; the next producer initializes each payload before publication.
        for (i, slot) in self.slots.iter().enumerate() {
            slot.sequence.store(i, Ordering::Relaxed);
        }
        self.counters.head().store(0, Ordering::Relaxed);
        self.counters.tail().store(0, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn small(capacity: usize, bits: u32) -> Self {
        let mut q = Self::new(capacity, Layout::Compact).unwrap();
        assert!(bits < usize::BITS && (1usize << bits) > capacity * 2);
        q.limit = (1usize << bits) - capacity;
        q
    }
    #[cfg(test)]
    pub(crate) fn paused_push(&self, value: T, pause: impl FnOnce()) -> Result<(), T> {
        self.push_inner(value, pause)
    }
}
impl<T> Drop for Queue<T> {
    fn drop(&mut self) {
        // &mut self excludes all operations and guards. No production operation
        // can unwind after reservation; therefore all remaining tickets published.
        // try_pop moves each T once; MaybeUninit itself never destroys payloads.
        while let Some(value) = self.try_pop() {
            drop(value);
        }
    }
}
